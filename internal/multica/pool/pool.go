// Package pool is the manager's pod side for Multica: it lends the core
// pods (it holds the sandbox service) and plays the Multica server toward the
// stock daemon in each pod (multica.DaemonAPI). It knows which tenants each
// pod's daemon registered for, holds the pod tokens and the wake sockets, and
// relays the pods' task reports upstream once the core said the task is the
// pod's. It keeps no record of which task runs where: the core does, and the
// pool asks it.
package pool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"sandbox-manager/internal/core"
	"sandbox-manager/internal/multica"
	"sandbox-manager/internal/policy"
	"sandbox-manager/internal/sandbox"
)

// Service is the sandbox service as the pool uses it: the Service interface,
// plus the in-process plumbing beside it.
type Service interface {
	sandbox.Service
	// Authenticate returns the pod that holds a pod token.
	Authenticate(ticket string) (sandbox.PodID, bool)
	Registered(sandbox.PodID)
	// Inventory lists every pod with its state.
	Inventory() sandbox.Inventory
	// Pod reports one pod; false when the service does not know it.
	Pod(id sandbox.PodID) (sandbox.PodInfo, bool)
	// Want says how many ready pods the work in sight could take.
	Want(n int)
	// Adopt takes over the pods a previous run held, each in the state it
	// wanted, and deletes the others.
	Adopt(ctx context.Context, held []sandbox.Held) error
}

// Core is what the pool asks and tells the core.
type Core interface {
	RestoredHandoff(pod, task string, generation int) (core.Task, bool)
	NextForGeneration(ctx context.Context, pod string, generation int, takes func(payload json.RawMessage) bool) json.RawMessage
	Owns(pod, task string) bool
	TaskEnded(pod, task, reason string)
	TaskRunning(pod, task string)
	MayServe(pod, tenant string) core.Verdict
	PodServes(pod, tenant string)
	PodLost(pod, why string)
	Touch()
	StoreProblem() string
}

// Source is what the pool asks the task source directly: the registrations,
// which do not touch the policy.
type Source interface {
	NotReady() string
	Tenants() []multica.WorkspaceRef
	Served(id string) (string, bool)
	Register(ctx context.Context, pod string, req multica.Registration) (map[string]json.RawMessage, string, *multica.PodError)
	RuntimeServed(runtimeID string) bool
	RuntimeIDs(string, policy.Kind) []string
	RuntimeWorkspace(runtimeID string) (string, bool)
	RuntimeGone(runtimeID string) bool
	ModelsReported(runtimeID string, report []byte)
}

// Config configures a Pool.
type Config struct {
	Routes map[policy.Kind]policy.Route
	Log    *slog.Logger
	Now    func() time.Time
	// Service is the sandbox service the pods are reached through.
	Service Service
	// Client relays the pods' requests upstream.
	Client *multica.Client
	// Wake serves the wake socket; without it pods only poll.
	Wake bool
}

// Pool is the pod side.
type Pool struct {
	cfg    Config
	log    *slog.Logger
	svc    Service
	api    *multica.DaemonAPI
	core   Core
	source Source

	mu sync.Mutex
	// registered are, by pod ID, the tenants each pod's daemon registered
	// for, whether the core holds the pod or not.
	registered map[string]map[string]registration
	stats      RegistrationStats
	now        func() time.Time
}

// New returns the pool. Connect gives it the core and the source before it
// serves anything.
func New(cfg Config) *Pool {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	p := &Pool{now: time.Now, cfg: cfg, log: cfg.Log, svc: cfg.Service, registered: map[string]map[string]registration{}}
	p.api = multica.NewDaemonAPI(multica.DaemonAPIConfig{
		Log: cfg.Log, Now: cfg.Now, Wake: cfg.Wake, Backend: backend{p}, Forward: cfg.Client.Forward,
	})
	return p
}

// Connect gives the pool the core and the source.
func (p *Pool) Connect(c Core, s Source) {
	p.core, p.source = c, s
}

// Handler serves the daemon protocol to the pods, and the sandbox service's
// own pod paths beside it.
func (p *Pool) Handler() http.Handler { return p.api.Handler() }

// Notifier is what the sandbox service tells about held pods: the pool
// passes it on to the core.
func (p *Pool) Notifier() sandbox.Notifier { return notifier{p} }

type notifier struct{ p *Pool }

func (n notifier) Lost(id sandbox.PodID, why string) { n.p.core.PodLost(string(id), why) }

// What the core asks (core.Pool).

// Acquire takes a ready pod that served no one from the sandbox service.
func (p *Pool) Acquire(ctx context.Context, runtime string) (string, error) {
	svc := p.svc
	if f, ok := svc.(*sandbox.Fleet); ok {
		svc = f.Member(runtime)
	}
	id, err := svc.Create(ctx)
	if errors.Is(err, sandbox.ErrNoCapacity) {
		return "", core.ErrNoCapacity
	}
	return string(id), err
}

// HandBack hands a pod back to the sandbox service, which deletes it.
func (p *Pool) HandBack(ctx context.Context, pod string, why core.HandBack) error {
	return p.svc.Delete(ctx, sandbox.PodID(pod), sandbox.AuditLabel{
		Reason: why.Reason, TaskID: why.TaskID, WorkspaceID: why.Tenant, Initiator: why.Initiator,
	})
}

// Pause has the sandbox service pause a pod.
func (p *Pool) Pause(ctx context.Context, pod string) error {
	err := p.svc.Pause(ctx, sandbox.PodID(pod))
	p.mu.Lock()
	delete(p.registered, pod)
	p.mu.Unlock()
	return err
}

// TryResumeAfterPause only reserves local capacity. Resume still follows.
func (p *Pool) TryResumeAfterPause(id string) bool {
	svc, ok := p.svc.(interface{ TryResumeAfterPause(sandbox.PodID) bool })
	return ok && svc.TryResumeAfterPause(sandbox.PodID(id))
}

// Resume has the sandbox service resume a pod.
func (p *Pool) Resume(ctx context.Context, pod string) error {
	err := p.svc.Resume(ctx, sandbox.PodID(pod))
	if errors.Is(err, sandbox.ErrNoRoom) {
		return core.ErrNoRoom
	}
	return err
}

func podInfo(sp sandbox.PodInfo) core.PodInfo {
	return core.PodInfo{ResumeDeferred: sp.ResumeDeferred, ReservedDeletion: sp.ReservedDeletion, Runtime: sp.Runtime, ID: string(sp.ID), Name: sp.Label, State: core.PodState(sp.State), CreatedAt: sp.CreatedAt, LastSeen: sp.LastSeen, Reason: sp.Reason}
}

// Pod reports one pod.
func (p *Pool) Pod(id string) (core.PodInfo, bool) {
	sp, ok := p.svc.Pod(sandbox.PodID(id))
	if !ok {
		return core.PodInfo{}, false
	}
	return podInfo(sp), true
}

// Pods lists every pod, in creation order, and forgets the registrations
// of pods the sandbox service no longer lists.
func (p *Pool) Pods() []core.PodInfo {
	inv := p.svc.Inventory()
	out := make([]core.PodInfo, 0, len(inv.Pods))
	known := map[string]bool{}
	for _, sp := range inv.Pods {
		out = append(out, podInfo(sp))
		known[string(sp.ID)] = true
	}
	p.mu.Lock()
	for id := range p.registered {
		if known[id] {
			continue
		}
		if _, ok := p.svc.Pod(sandbox.PodID(id)); !ok {
			delete(p.registered, id)
		}
	}
	p.mu.Unlock()
	return out
}

// PrunedTotal counts the lost pods the sandbox service pruned.
func (p *Pool) PrunedTotal() int { return p.svc.Inventory().PrunedTotal }

// Health is how pod creation goes: the latest problem, whether pods are
// broken, and the latest failures.
func (p *Pool) Health() core.PodHealth {
	inv := p.svc.Inventory()
	h := core.PodHealth{Problem: inv.Problem, Broken: inv.Broken, Failures: make([]core.PodFailure, 0, len(inv.Failures)),
		FailureCounts: make(map[string]int, len(inv.FailureCounts))}
	for _, f := range inv.Failures {
		h.Failures = append(h.Failures, core.PodFailure{At: f.At, Pod: string(f.Pod), Phase: string(f.Phase), Kind: string(f.Kind),
			Permanent: f.Permanent(), What: f.What, Advice: f.Advice})
	}
	for k, n := range inv.FailureCounts {
		h.FailureCounts[string(k)] = n
	}
	return h
}

// Tenants lists the tenants the pod's daemon registered for, sorted.
func (p *Pool) Tenants(pod string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, 0, len(p.registered[pod]))
	for id := range p.registered[pod] {
		if p.currentLocked(pod, id, "", false) {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

// Adopt restores pods without trusting old registrations.
func (p *Pool) Adopt(ctx context.Context, pods []core.HeldPod) error {
	ids := make([]sandbox.Held, 0, len(pods))
	for _, pd := range pods {
		ids = append(ids, sandbox.Held{ResumeAt: pd.ResumeAt, ClaimedAt: pd.ClaimedAt,
			Runtime: pd.Runtime, ID: sandbox.PodID(pd.ID), Paused: pd.Paused})
	}
	return p.svc.Adopt(ctx, ids)
}

// Want passes on how many ready pods the work in sight could take.
func (p *Pool) Want(runtime string, n int) {
	if f, ok := p.svc.(*sandbox.Fleet); ok {
		f.Member(runtime).Want(n)
		return
	}
	p.svc.Want(n)
}

// Wake tells a pod over its wake socket that a task is placed on it.
func (p *Pool) Wake(pod string) { p.api.WakePod(pod) }

// Preferred reports whether the pod has a wake socket, so it picks a task up
// at once.
func (p *Pool) Preferred(pod string) bool { return p.api.Wakeable(pod) }

// What the source tells (tasksource.Pods).

// NotifyWorkspacesChanged makes the daemons read their workspace list again.
func (p *Pool) NotifyWorkspacesChanged(now bool) {
	if now {
		p.api.NotifyWorkspacesChangedNow()
	} else {
		p.api.NotifyWorkspacesChangedLimited()
	}
}

// NoteModelRequest hands a model list request to the pods of the runtime.
func (p *Pool) NoteModelRequest(runtimeID, id string) { p.api.NoteModelRequest(runtimeID, id) }

// HasLivePods reports whether any pod is not lost.
func (p *Pool) HasLivePods() bool {
	for _, sp := range p.svc.Inventory().Pods {
		if sp.State != sandbox.PodLost {
			return true
		}
	}
	return false
}

// The daemon protocol's questions (multica.Backend).

type backend struct{ p *Pool }

var _ multica.Backend = backend{}

// Degraded is why the manager does not work as it should: Multica cannot be
// reached, the dispatch record cannot be written, or no pod starts.
func (b backend) Degraded() string {
	if why := b.p.source.NotReady(); why != "" {
		return why
	}
	if why := b.p.core.StoreProblem(); why != "" {
		return "the dispatch record cannot be written: " + why
	}
	if broken := b.p.svc.Inventory().Broken; broken != "" {
		return "pods do not start: " + broken
	}
	return ""
}

func (b backend) PodByToken(ticket string) (string, bool) {
	id, ok := b.p.svc.Authenticate(ticket)
	return string(id), ok
}

func (b backend) ServedWorkspaces() []multica.WorkspaceRef { return b.p.source.Tenants() }

func (b backend) ServedWorkspace(id string) (string, bool) { return b.p.source.Served(id) }

func (b backend) RuntimeServed(runtimeID string) bool { return b.p.source.RuntimeServed(runtimeID) }

// RestoredSkillWorkspace checks the stored upstream claim, never the pod's
// request body. A fresh claim had to pass the runtime and registration checks
// in ClaimFor before the previous leader could hand it to the pod.
func (b backend) RestoredSkillWorkspace(podID, taskID, runtimeID string) (string, bool) {
	p := b.p
	sp, ok := p.svc.Pod(sandbox.PodID(podID))
	if !ok || sp.State != sandbox.PodHeld || runtimeID == "" || p.source.RuntimeGone(runtimeID) {
		return "", false
	}
	task, ok := p.core.RestoredHandoff(podID, taskID, sp.Generation)
	if !ok || task.Tenant == "" || (len(p.cfg.Routes) > 0 && p.cfg.Routes[task.Kind].Runtime != sp.Runtime) {
		return "", false
	}
	t, err := multica.ParseClaimed(task.Payload)
	if err != nil || t.ID != taskID || t.RuntimeID != runtimeID || t.Key() != task.Key || strings.ToLower(t.WorkspaceID) != task.Tenant {
		return "", false
	}
	ws, ok := p.source.Served(task.Tenant)
	if !ok || ws != task.Tenant {
		return "", false
	}
	ids := p.source.RuntimeIDs(ws, task.Kind)
	return ws, len(ids) == 0 || slices.Contains(ids, runtimeID)
}

// RegisterPod registers the pod's daemon for a workspace: the source
// registers the workspace's runtimes upstream on the first pod's behalf and
// answers, and the core learns the pod can serve the workspace. The
// registration must still match the pod generation after the upstream call.
func (b backend) RegisterPod(ctx context.Context, podID string, reg multica.Registration) (map[string]json.RawMessage, *multica.PodError) {
	start := b.p.now()
	before, _ := b.p.svc.Pod(sandbox.PodID(podID))
	resp, tenant, perr := b.p.source.Register(ctx, podID, reg)
	var refs []multica.RuntimeRef
	_ = json.Unmarshal(resp["runtimes"], &refs)
	p := b.p
	p.mu.Lock()
	p.stats.Requests++
	p.stats.Seconds += p.now().Sub(start).Seconds()
	if perr != nil || len(refs) == 0 {
		p.stats.Failures++
		p.stats.LastFailed = true
		delete(p.registered[podID], reg.WorkspaceID)
		p.mu.Unlock()
		return resp, perr
	}
	sp, ok := p.svc.Pod(sandbox.PodID(podID))
	if !ok || before.Generation != sp.Generation || (!active(sp) && !sp.Registering) {
		p.mu.Unlock()
		return resp, nil // heartbeat requests a fresh registration once running
	}
	if p.registered[podID] == nil {
		p.registered[podID] = map[string]registration{}
	}
	r := registration{generation: sp.Generation, seen: map[string]time.Time{}}
	for _, rt := range refs {
		if rt.ID != "" {
			r.seen[rt.ID] = p.now()
		}
	}
	if len(r.seen) == 0 {
		p.stats.Failures++
		p.stats.LastFailed = true
		p.mu.Unlock()
		return resp, nil
	}
	p.stats.LastFailed = false
	p.registered[podID][tenant] = r
	p.svc.Registered(sp.ID)
	p.mu.Unlock()
	b.p.core.PodServes(podID, tenant)
	b.p.log.Info("pod daemon registered", "pod_id", podID, "workspace_id", tenant)
	return resp, nil
}

// HeartbeatPod takes a pod daemon's heartbeat. It says nothing of the pod's
// liveness, which the sandbox service judges from the control channel, and
// is not relayed: the source heartbeats the runtimes itself.
func (b backend) HeartbeatPod(ctx context.Context, podID, runtimeID string) *multica.PodError {
	b.p.core.Touch()
	if b.p.source.RuntimeGone(runtimeID) {
		// Multica deleted this runtime and the source dropped the
		// registration; this answer makes the daemon register the workspace
		// again, which registers it upstream anew. The stock daemon does
		// that only on a 404 whose body says "runtime not found"
		// (daemon.isRuntimeNotFoundError).
		return &multica.PodError{Status: http.StatusNotFound, Msg: "runtime not found: the runtime was deleted upstream; register again"}
	}
	if ws, ok := b.p.source.RuntimeWorkspace(runtimeID); !ok || !b.p.heartbeat(podID, ws, runtimeID) {
		// The daemon registered before the manager last started, so the
		// manager does not know the runtime, or that the pod serves its
		// workspace. The same answer makes it register again, which tells
		// the manager.
		return &multica.PodError{Status: http.StatusNotFound, Msg: "runtime not found: the manager restarted; register again"}
	}
	return nil
}

// ClaimFor hands the polling pod the task placed on it. A pod that does not
// run as held (one being paused, whose daemon still polls, or one whose
// resumed incarnation the service has not reported yet) gets nothing.
func (b backend) ClaimFor(ctx context.Context, podID string, takes func(json.RawMessage) bool) json.RawMessage {
	sp, ok := b.p.svc.Pod(sandbox.PodID(podID))
	if !ok || sp.State != sandbox.PodHeld {
		return nil
	}
	task := b.p.core.NextForGeneration(ctx, podID, sp.Generation, func(raw json.RawMessage) bool {
		t, err := multica.ParseClaimed(raw)
		if err != nil {
			return false
		}
		ws, ok := b.p.source.RuntimeWorkspace(t.RuntimeID)
		return ok && ws == strings.ToLower(t.WorkspaceID) && len(b.p.FilterRuntimes(podID, ws, []string{t.RuntimeID})) > 0 && takes(raw)
	})
	if task != nil {
		b.p.markTask(ctx, podID, task)
	}
	return task
}

// markTask has the sandbox service note the task the pod runs, before the
// pod gets it, so the sandbox gateway finds the task from the pod's address
// at the agent's first call. A failure is logged: the task still runs, and
// the gateway, when it checks, refuses the agent's calls.
func (p *Pool) markTask(ctx context.Context, podID string, task json.RawMessage) {
	var t struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(task, &t) != nil || t.ID == "" {
		return
	}
	c, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := p.svc.MarkTask(c, sandbox.PodID(podID), t.ID); err != nil {
		p.log.Warn("note the pod's task in the sandbox service", "pod_id", podID, "task_id", t.ID, "error", err)
	}
}

// ReposRoute is the route for the pod to read a workspace's repos and
// settings with the account's credential, when it may: it holds a task of the
// workspace, or it is warm (it served no one) and registered for the
// workspace. A pod working for another workspace, a pod that served a task
// and has none placed on it, and an unknown pod read nothing.
func (b backend) ReposRoute(podID, workspaceID string) (*multica.Route, bool) {
	switch b.p.core.MayServe(podID, workspaceID) {
	case core.Allowed:
		return &multica.Route{AccountAuth: true}, true
	case core.Denied:
		return nil, false
	case core.NotHeld:
		sp, ok := b.p.svc.Pod(sandbox.PodID(podID))
		if !ok || sp.State != sandbox.PodFree {
			return nil, false
		}
	}
	if !b.p.Registered(podID, workspaceID) {
		return nil, false
	}
	return &multica.Route{AccountAuth: true}, true
}

// ModelsReported hands a pod's model list report to the source, which reuses
// it for every runtime of the provider.
func (b backend) ModelsReported(runtimeID string, report []byte) {
	b.p.source.ModelsReported(runtimeID, report)
}

// TaskRoute is the route for a pod's report on a task, provided the task is
// leased to that pod. A start report Multica took marks the task running, so
// the pod is not handed it again. A terminal report (complete, fail,
// cancel-ack) ends the lease once Multica took it. It also ends when Multica
// refuses it with 401, 403 or 404: the PAT lost access, or the task or its
// runtime is gone, so Multica no longer knows the task and nothing will ever
// end it there.
func (b backend) TaskRoute(podID, taskID, action string) (*multica.Route, bool) {
	if !b.p.core.Owns(podID, taskID) {
		return nil, false
	}
	route := &multica.Route{AccountAuth: true, After: func(status int) {
		if multica.StartAction(action) && status >= 200 && status <= 299 {
			b.p.core.TaskRunning(podID, taskID)
			return
		}
		if !multica.TerminalAction(action) {
			return
		}
		var reason string
		switch {
		case status >= 200 && status <= 299:
			reason = "pod reported " + action
		case status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusNotFound:
			reason = fmt.Sprintf("upstream refused the pod's %s report (HTTP %d)", action, status)
			b.p.log.Warn("lease ended: upstream refused a terminal report", "task_id", taskID, "action", action, "status", status)
		default:
			return
		}
		b.p.core.TaskEnded(podID, taskID, reason)
	}}
	return route, true
}

// ExpectResume only affects background replenishment. Resume still checks room.
func (p *Pool) ExpectResume(id string) {
	if svc, ok := p.svc.(interface{ ExpectResume(sandbox.PodID) }); ok {
		svc.ExpectResume(sandbox.PodID(id))
	}
}

func (p *Pool) CancelResumeRetry(id string) {
	if svc, ok := p.svc.(interface{ CancelResumeRetry(sandbox.PodID) }); ok {
		svc.CancelResumeRetry(sandbox.PodID(id))
	}
}
