// Package policy is the pure part of the core's decisions: which
// tenant claims next and for which runtime kind, where a claimed task goes,
// whether a claim may have a pod, which pod is deleted when the budget is
// full, and when held and idle pods end.
//
// A pod serves one key at a time. It is warm until its first task, then
// belongs to that task's tenant. A clean task makes the pod clean for good.
//
//   - running while it has a task;
//   - lingering for its task's key, running, for the linger time once the
//     task ended, then held;
//   - held for its task's key, for the tenant's hold timeout, once the task
//     ended (or its linger did), then deleted;
//   - for the pool kind, idle once a task with no key (or no hold) ended,
//     until the maximum idle lifetime. A clean pod is deleted instead.
//
// A lingering pod runs and counts in the budget: a task of its key placed on
// it runs at once, with no resume. It is paused, and held, when its linger
// ends or when work waits for its room (makeRoom).
//
// A held pod is paused (Pause): its files are kept for its key and it runs
// no pod, so it takes no room in the budget and occupies nothing. A task of
// its key placed on it resumes it (Resume), which needs a pod: room in the
// budget, or the warm or idle pod its claim was made against, which gives
// way. A pause earns its place only for a key: an idle pod waits running,
// in the budget, for its tenant's next pool task, and is deleted when a
// claim with a queued task needs its room. A running pod is never deleted
// to make room: a budget full of running tasks waits for one to end.
//
// It knows only the pods the caller acquired and has not deleted. It asks for
// a pod with Acquire, learns of one with PodAcquired, and forgets a pod when
// it decides a Delete or hears it was lost.
//
// It is pure and deterministic: no network, no goroutines, no locks, and the
// time comes from the injected clock. Events go in through the Policy methods
// and decisions come out; the caller carries the decisions out. A Policy is
// not safe for concurrent use: the core calls it under its own lock.
//
// It knows nothing of Kubernetes or Multica: a tenant is the unit quota,
// guarantees and keys are scoped to (for Multica, a workspace), and a key is
// an opaque string the caller derives (for Multica, the issue, else the chat
// session).
package policy

import (
	"cmp"
	"fmt"
	"slices"
	"time"
)

// Kind is a runtime kind: which pods a task may run on.
type Kind string

// The runtime kinds.
const (
	// KindPool tasks may take an idle pod of their tenant that served
	// another key.
	KindPool Kind = "pool"
	// KindClean tasks take their key's held pod or a pod that served no one.
	KindClean Kind = "clean"
)

// KindsOrPool is the runtime kinds served: kinds, or the pool runtime alone
// when none is given.
func KindsOrPool(kinds []Kind) []Kind {
	if len(kinds) == 0 {
		return []Kind{KindPool}
	}
	return kinds
}

// Phase is where a pod is in its life.
type Phase string

// The phases of a pod. Held pods are paused; idle ones run.
const (
	PhaseWarm    Phase = "warm"
	PhaseRunning Phase = "running"
	PhaseHeld    Phase = "held"
	PhaseLinger  Phase = "lingering"
	PhaseIdle    Phase = "idle"
)

// Paused reports whether a pod in this phase is paused: it runs no pod.
func (ph Phase) Paused() bool { return ph == PhaseHeld }

// Defaults applied to a zero Config field.
const (
	DefaultMaxIdle = 24 * time.Hour
	// DefaultRemovedReason is the deletion reason of a removed tenant's
	// pods.
	DefaultRemovedReason = "tenant removed"
)

// Reasons the policy gives.
const (
	reasonHoldExpired = "hold expired"
	reasonIdle        = "idle for its maximum idle lifetime"
	reasonGiveWay     = "a paused pod resumes in its place"
	reasonRoom        = "idle, its room taken for queued work"
)

// Config configures a Policy.
// Route binds a persisted registration to a shared physical budget.
type Route struct {
	Runtime string
	Max     int
	Clean   bool
}
type Config struct {
	Routes  map[Kind]Route
	Runtime func(string) string

	// Ready verifies current registration before reserving a claim.
	Ready func(pod, tenant string, kind Kind) bool
	// SharedKey selects keys that keep one pod for all their tasks.
	SharedKey    func(string) bool
	TaskSlots    int
	CleanEnabled bool
	// Now is the clock. Nil means time.Now.
	Now func() time.Time
	// HoldTimeout is how long a pod is held, paused, for its task's key
	// once the task ended. Zero holds nothing.
	HoldTimeout time.Duration
	// Linger is how long a pod whose task had a key and a hold stays
	// running for that key before it is paused and held: a task of the key
	// placed on it meanwhile needs no resume. It counts in the budget, and
	// gives way to waiting work. The key's task is claimed against a warm
	// or idle pod, as for a held key, and runs on the lingering pod. Zero
	// pauses at once.
	Linger time.Duration
	// NoPause says the caller's pool cannot pause a pod: no key is held,
	// whatever the hold timeouts, and a task's pod ends as one with no key
	// does.
	NoPause bool
	// MaxIdle is how long an idle pool runtime pod is kept, running, while
	// no claim needs its room. Zero means DefaultMaxIdle.
	MaxIdle time.Duration
	// MaxPods is the budget: the most pods that run, warm, starting,
	// running and idle, there may be at once; held pods are paused and do
	// not count. Zero leaves the budget to the pool: it is full whenever the
	// pool has no pod to give and none is starting.
	MaxPods int
	// Backoff is how long a tenant is not claimed from after its upstream
	// failed a claim.
	Backoff time.Duration
	// RemovedReason is the deletion reason of a removed tenant's pods, in
	// the caller's words. Empty means DefaultRemovedReason.
	RemovedReason string
}

// TenantSettings is what the policy knows of one served tenant.
type TenantSettings struct {
	// Quota caps the pods the tenant's running tasks and claims in flight
	// may occupy at once. Held and idle pods do not count. Zero means no
	// cap.
	Quota int
	// HoldTimeout is the tenant's own hold timeout. Nil means the default.
	HoldTimeout *time.Duration
	// Guarantee is the number of pods kept for the tenant: while it
	// occupies fewer, other tenants may not take the rest (see share.go).
	Guarantee int
	// Weight shares out the pods beyond the guarantees. Zero means one.
	Weight int
	// LendingLimit is the part of the guarantee other tenants may borrow
	// while the tenant wants no pod, from 0 (the default: nothing is lent)
	// to Guarantee. The rest, the reserved part, is never lent. A borrowed
	// pod comes back when the borrower's task on it ends (see share.go).
	LendingLimit int
}

// Task is what the policy knows of a claimed task.
type Task struct {
	ID     string
	Tenant string
	// Kind is the kind of the runtime the task was claimed for.
	Kind Kind
	// Key is what the task's pod is held for once it ends; empty for none.
	Key string
}

// Target is what one claim is made for: a tenant's runtimes of one kind.
type Target struct {
	Tenant string
	Kind   Kind
}

type podState struct {
	id  string
	seq uint64
	// tenants are the tenants the pod's daemon registered for; it is given
	// only their tasks.
	tenants map[string]bool
	phase   Phase
	// tenant is fixed. A clean placement keeps the pod exclusive to its key.
	tenant string
	kind   Kind
	key    string
	tasks  []*taskState
	claim  *claimInFlight
	// since and until have the phase-specific meanings in PodInfo.
	since, until time.Time
}

type taskState struct {
	Task
	started bool
	pod     *podState
	// waitingSince is set while the task waits for a pod.
	waitingSince time.Time
	// A handback already paid for this placement. After a refusal
	// reconsider it only with a new dispatch tick's capacity snapshot.
	reclaimed, awaitCapacity bool
}

type claimInFlight struct {
	probed      *pendingList
	previous    Target
	matchedWarm bool
	hint        *Pending // expected queue head, never authoritative for placement
	id          ClaimID
	pod         *podState
	target      Target
}

// Policy is the policy's state. See the package comment.
type Policy struct {
	cfg     Config
	pods    map[string]*podState
	seq     uint64
	tenants map[string]TenantSettings
	backoff map[Target]time.Time
	pending map[Target]*pendingList
	// unread are the targets whose last pending list could not be read.
	unread   map[Target]bool
	tasks    map[string]*taskState
	waiting  []*taskState
	inFlight map[ClaimID]*claimInFlight
	// lastTarget is the target claimed for last; targets claimed for
	// without a queued task take turns after it.
	lastTarget Target
	// lastResume orders held-to-running placements at Postgres precision.
	lastResume time.Time
	// livePods is the number of pods that run, as the latest claim request
	// said, kept up to date with the pauses, resumes and deletions decided
	// since.
	livePods  int
	nextClaim ClaimID
	// startingFor are the tenants an idle pod was deleted for (roomFor),
	// oldest first: the pod starting in its room counts for that tenant
	// (see share.go) until a pod is acquired.
	startingFor []Target
	capacity    map[string]Capacity
}

// New returns a policy with no pods and no tenants.
func New(cfg Config) (*Policy, error) {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HoldTimeout < 0 || cfg.Linger < 0 || cfg.MaxIdle < 0 || cfg.MaxPods < 0 || cfg.Backoff < 0 {
		return nil, fmt.Errorf("hold timeout, linger, idle lifetime, budget and backoff must not be negative")
	}
	if cfg.MaxIdle == 0 {
		cfg.MaxIdle = DefaultMaxIdle
	}
	if cfg.RemovedReason == "" {
		cfg.RemovedReason = DefaultRemovedReason
	}
	return &Policy{
		cfg: cfg, pods: map[string]*podState{}, tenants: map[string]TenantSettings{},
		backoff: map[Target]time.Time{}, pending: map[Target]*pendingList{}, unread: map[Target]bool{}, tasks: map[string]*taskState{},
		inFlight: map[ClaimID]*claimInFlight{},
	}, nil
}

// SetTenant adds a served tenant or changes its settings. The settings
// apply from now on.
func (p *Policy) SetTenant(id string, s TenantSettings) error {
	if s.Quota < 0 || s.Guarantee < 0 || s.Weight < 0 {
		return fmt.Errorf("tenant %s: quota, guarantee and weight must not be negative", id)
	}
	if s.LendingLimit < 0 || s.LendingLimit > s.Guarantee {
		return fmt.Errorf("tenant %s: lending limit %d must be from 0 to the guarantee, %d", id, s.LendingLimit, s.Guarantee)
	}
	if s.HoldTimeout != nil && *s.HoldTimeout < 0 {
		return fmt.Errorf("tenant %s: hold timeout must not be negative", id)
	}
	p.tenants[id] = s
	return nil
}

// RemoveTenant stops claiming from a tenant. Its tasks run on; its held and
// idle pods, which nothing can use any more, are deleted, and so is each of
// its running pods when its task ends.
func (p *Policy) RemoveTenant(id string) []Decision {
	delete(p.tenants, id)
	for tg := range p.backoff {
		if tg.Tenant == id {
			delete(p.backoff, tg)
		}
	}
	p.startingFor = slices.DeleteFunc(p.startingFor, func(t Target) bool { return t.Tenant == id })
	for tg := range p.pending {
		if tg.Tenant == id {
			delete(p.pending, tg)
		}
	}
	for tg := range p.unread {
		if tg.Tenant == id {
			delete(p.unread, tg)
		}
	}
	var ds []Decision
	for _, pd := range p.sortedPods() {
		if pd.tenant == id && (pd.phase == PhaseHeld || pd.phase == PhaseLinger || pd.phase == PhaseIdle) {
			ds = append(ds, p.delete(pd, Delete{Pod: pd.id, Reason: p.cfg.RemovedReason}))
		}
	}
	return ds
}

// PodAcquired records a ready pod the caller acquired, warm, with the
// tenants its daemon registered for. A new pod ends the oldest start made
// for a tenant: the pod is warm now, for whichever claim comes first. Tasks
// waiting for a pod are placed first.
func (p *Policy) PodAcquired(pod string, tenants ...string) []Decision {
	pd := p.pods[pod]
	if pd == nil {
		p.seq++
		pd = &podState{id: pod, seq: p.seq, tenants: map[string]bool{}, phase: PhaseWarm}
		p.pods[pod] = pd
		for i, tg := range p.startingFor {
			if p.matches(pod, tg.Kind) {
				p.startingFor = slices.Delete(p.startingFor, i, i+1)
				break
			}
		}
	}
	for _, t := range tenants {
		pd.tenants[t] = true
	}
	return p.placeWaiting()
}

// PodRestored records a pod a previous run of the caller left, in the phase
// it was in: a running pod's task runs on, started or not as info says, a
// hold ends at its own end and an idle pod ages from when it became idle.
// The pod serves its own tenant only. A warm one is PodAcquired with no
// tenant yet.
func (p *Policy) PodRestored(pod string, info PodInfo) []Decision {
	if info.Phase == PhaseWarm || info.Phase == "" {
		return p.PodAcquired(pod)
	}
	p.seq++
	pd := &podState{id: pod, seq: p.seq, tenants: map[string]bool{info.Tenant: true}, phase: info.Phase,
		tenant: info.Tenant, kind: info.Kind, key: info.Key, since: info.Since, until: info.Until}
	p.pods[pod] = pd
	if info.Phase == PhaseRunning {
		if info.Since.After(p.lastResume) {
			p.lastResume = info.Since
		}
		ts := &taskState{Task: Task{ID: info.Task, Tenant: info.Tenant, Kind: info.Kind, Key: info.Key}, started: info.Started, pod: pd}
		pd.tasks = append(pd.tasks, ts)
		p.tasks[ts.ID] = ts
	}
	return p.placeWaiting()
}

// TaskRestored records a task a previous run of the caller claimed and left
// on no pod: it waits for one, as a task whose pod was lost before it
// started does.
func (p *Policy) TaskRestored(t Task) []Decision {
	p.wait(&taskState{Task: t})
	return p.placeWaiting()
}

// PodRegistered records that the daemon of a held pod registered for a
// tenant. A pod the policy does not hold is ignored.
func (p *Policy) PodRegistered(pod, tenant string) []Decision {
	pd := p.pods[pod]
	if pd == nil {
		return nil
	}
	pd.tenants[tenant] = true
	return p.placeWaiting()
}

// PodLost records that a held pod is gone. A started task on it is failed
// with failReason and its lease ended with endReason; a task placed on it
// that it had not picked up waits for another pod. The pod is forgotten.
func (p *Policy) PodLost(pod, failReason, endReason string) []Decision {
	pd := p.pods[pod]
	if pd == nil {
		return nil
	}
	if r := pd.claim; r != nil {
		delete(p.inFlight, r.id)
	}
	delete(p.pods, pod)
	var ds []Decision
	for _, ts := range pd.tasks {
		ts.pod = nil
		if ts.started {
			delete(p.tasks, ts.ID)
			ds = append(ds, Fail{Task: ts.ID, Tenant: ts.Tenant, Reason: failReason}, EndLease{Task: ts.ID, Reason: endReason})
		} else {
			p.wait(ts)
		}
	}
	return append(ds, p.placeWaiting()...)
}

// ResumeRefused records that the caller's pool had no room to resume a pod
// a task was placed on: its count of the pods that run is ahead of the one
// the policy last heard (a create in flight). The pod is held again for its
// key, paused, and its task is placed again with the budget taken as full:
// a warm or idle pod gives way, or the task waits for a pod.
// An unavailable listing says nothing about fullness. Wait for the next
// dispatch snapshot before considering any handback in that case.
func (p *Policy) ResumeRefused(pod string, unknown bool) []Decision {
	pd := p.pods[pod]
	if pd == nil || len(pd.tasks) == 0 || slices.ContainsFunc(pd.tasks, func(t *taskState) bool { return t.started }) {
		return nil
	}
	paid := slices.ContainsFunc(pd.tasks, func(t *taskState) bool { return t.reclaimed })
	for _, ts := range pd.tasks {
		ts.reclaimed, ts.awaitCapacity = paid, paid || unknown
		p.wait(ts)
	}
	pd.tasks = nil
	now := p.cfg.Now()
	pd.phase, pd.since, pd.until = PhaseHeld, now, now.Add(p.holdTimeout(pd.tenant))
	if paid || unknown || p.cfg.MaxPods == 0 {
		return nil // the pool keeps the budget: the next event places it
	}
	if len(p.cfg.Routes) > 0 {
		return nil
	}
	p.livePods = max(p.livePods, p.cfg.MaxPods)
	return p.placeWaiting()
}

// TaskStarted records that the pod picked up a task placed on it.
func (p *Policy) TaskStarted(id string) {
	if ts := p.tasks[id]; ts != nil {
		ts.started = true
	}
}

// TaskEnded records that a task is over. Its lease ends, and its pod lingers,
// running, for the task's key when there is a linger, else is held, paused; with no key or no hold timeout, a pool runtime
// pod becomes idle, running, and a clean pod is deleted. A removed tenant's
// pod is deleted.
func (p *Policy) TaskEnded(id, reason string) []Decision {
	ds := []Decision{EndLease{Task: id, Reason: reason}}
	ts := p.tasks[id]
	if ts == nil {
		return ds
	}
	delete(p.tasks, id)
	p.waiting = slices.DeleteFunc(p.waiting, func(w *taskState) bool { return w == ts })
	pd := ts.pod
	if pd == nil {
		return append(ds, p.placeWaiting()...)
	}
	pd.tasks = slices.DeleteFunc(pd.tasks, func(t *taskState) bool { return ts == t })
	if len(pd.tasks) > 0 {
		return ds
	}
	now := p.cfg.Now()
	_, served := p.tenants[pd.tenant]
	switch hold := p.holdTimeout(pd.tenant); {
	case !served:
		ds = append(ds, p.delete(pd, Delete{Pod: pd.id, Reason: p.cfg.RemovedReason, Task: id}))
	case ts.Key != "" && hold > 0 && p.cfg.Linger > 0:
		pd.phase, pd.since, pd.until = PhaseLinger, now, now.Add(p.cfg.Linger)
	case ts.Key != "" && hold > 0:
		pd.phase, pd.since, pd.until = PhaseHeld, now, now.Add(hold)
		ds = append(ds, p.pause(pd, id))
	case p.clean(pd.kind):
		ds = append(ds, p.delete(pd, Delete{Pod: pd.id, Reason: "task ended: " + reason, Task: id}))
	default:
		p.idle(pd, now)
	}
	return append(ds, p.placeWaiting()...)
}

// Tick lets time pass: lingering pods whose linger ended are paused and
// held, held pods whose hold ended are deleted (no task of
// their key came; a paused pod is worth keeping for its key only), idle pods
// past the maximum idle lifetime are deleted.
func (p *Policy) Tick() []Decision {
	ds := p.placeWaiting()
	now := p.cfg.Now()
	for _, pd := range p.sortedPods() {
		if pd.claim != nil {
			continue // left to the claim's outcome
		}
		if pd.phase == PhaseLinger && !now.Before(pd.until) {
			ds = append(ds, p.hold(pd, now, ""))
			continue
		}
		if pd.phase == PhaseHeld && !now.Before(pd.until) {
			ds = append(ds, p.delete(pd, Delete{Pod: pd.id, Reason: reasonHoldExpired}))
			continue
		}
		if pd.phase == PhaseIdle && !now.Before(pd.since.Add(p.cfg.MaxIdle)) {
			ds = append(ds, p.delete(pd, Delete{Pod: pd.id, Reason: reasonIdle}))
		}
	}
	// A startup deadline belongs to the pod. Undelivered work stays
	// recorded until placement or a terminal upstream reconciliation.
	return append(ds, p.placeWaiting()...)
}

// Busy reports whether a tenant still has tasks or claims in flight here.
func (p *Policy) Busy(tenant string) bool {
	for _, ts := range p.tasks {
		if ts.Tenant == tenant {
			return true
		}
	}
	for _, r := range p.inFlight {
		if r.target.Tenant == tenant {
			return true
		}
	}
	return false
}

// PodInfo describes a pod the policy holds.
type PodInfo struct {
	Phase Phase
	// Tenant and Kind are empty while the pod is warm.
	Tenant string
	Kind   Kind
	// Key is the key of the pod's task, or the key it is held for.
	Key string
	// Task is the task placed on or running on the pod; Started is set once
	// the pod picked it up.
	Task    string
	Started bool
	// Claimed is set while a claim in flight was made against the pod.
	Claimed bool
	// Since dates entry into held, lingering or idle. For a running pod
	// resumed from held it orders resume placements only. Until is when
	// a hold or linger ends.
	Since, Until time.Time
}

// Pod describes a pod the policy holds; false when it holds none by that ID.
func (p *Policy) Pod(id string) (PodInfo, bool) {
	pd := p.pods[id]
	if pd == nil {
		return PodInfo{}, false
	}
	info := PodInfo{Phase: pd.phase, Tenant: pd.tenant, Kind: pd.kind, Key: pd.key, Claimed: pd.claim != nil, Since: pd.since, Until: pd.until}
	if len(pd.tasks) > 0 {
		info.Task, info.Started = pd.tasks[0].ID, pd.tasks[0].started
	}
	return info, true
}

func (p *Policy) holdTimeout(tenant string) time.Duration {
	if p.cfg.NoPause {
		return 0
	}
	if s, ok := p.tenants[tenant]; ok && s.HoldTimeout != nil {
		return *s.HoldTimeout
	}
	return p.cfg.HoldTimeout
}

func (p *Policy) idle(pd *podState, since time.Time) {
	pd.phase, pd.key, pd.since, pd.until = PhaseIdle, "", since, time.Time{}
}

// hold pauses a lingering pod and holds it for its key from now. task is
// the task whose end caused it, empty when none did.
func (p *Policy) hold(pd *podState, now time.Time, task string) Decision {
	pd.phase, pd.since, pd.until = PhaseHeld, now, now.Add(p.holdTimeout(pd.tenant))
	return p.pause(pd, task)
}

// pause has the caller pause a pod that just became held: its pod goes, so
// it leaves room in the budget.
func (p *Policy) pause(pd *podState, task string) Decision {
	p.livePods = max(p.livePods-1, 0)
	return Pause{Pod: pd.id, Task: task}
}

// room reports whether one more pod may run: the budget has room for it.
func (p *Policy) room() bool {
	return p.cfg.MaxPods == 0 || p.livePods < p.cfg.MaxPods
}

// delete forgets a pod the caller is to delete.
func (p *Policy) delete(pd *podState, d Delete) Decision {
	if r := pd.claim; r != nil {
		delete(p.inFlight, r.id)
	}
	delete(p.pods, pd.id)
	if !pd.phase.Paused() {
		p.livePods = max(p.livePods-1, 0)
	}
	return d
}

func (p *Policy) sortedPods() []*podState {
	out := make([]*podState, 0, len(p.pods))
	for _, pd := range p.pods {
		out = append(out, pd)
	}
	slices.SortFunc(out, func(a, b *podState) int { return cmp.Compare(a.id, b.id) })
	return out
}

// Placement.

// placeFor is the pod a task goes to, nil when none can take it now: its
// key's lingering pod, which runs already, its key's held pod, then (pool) an idle pod of its tenant, then a warm pod.
// claimedOn, the pod the task's claim was made against, is preferred among
// equals. A held pod is paused, so it takes it only with room in the budget
// for its pod, or when a running pod with no task gives way: giveWay,
// claimedOn (warm or idle) or else a warm or idle pod of the tenant, is then
// to be deleted.
func (p *Policy) placeFor(ts *taskState, claim *claimInFlight) (pd, giveWay *podState) {
	var claimedOn *podState
	if claim != nil {
		claimedOn = claim.pod
	}
	// A replacement or a claim whose actual key differs from the hint
	// may consume an additional pod. Recheck the reservation at placement.
	owner := p.sharedPod(ts.Tenant, ts.Kind, ts.Key)
	if owner != nil && owner.phase == PhaseRunning {
		return owner, nil
	}
	if p.cfg.MaxPods > 0 && !p.mayTakePod(ts.Tenant) {
		return nil, nil
	}
	free := func(pd *podState) bool {
		return pd.tenants[ts.Tenant] && (pd.claim == nil || pd == claimedOn)
	}
	// resumable is the warm pod that gives way for a paused pod to resume,
	// nil when there is room; false when there is neither.
	resumable := func() (*podState, bool) {
		if p.hasRoom(ts.Kind) {
			return nil, true
		}
		if claimedOn != nil && (claimedOn.phase == PhaseWarm || claimedOn.phase == PhaseIdle) {
			return claimedOn, true
		}
		if w := p.warmPod(ts.Tenant, ts.Kind, claimedOn); w != nil {
			return w, true
		}
		if w := p.idlePod(ts.Tenant, ts.Kind, claimedOn); w != nil {
			return w, true
		}
		return nil, false
	}
	if owner != nil {
		// A reservation is only a hint. A concurrent claim for this key may
		// already have established ownership before this claim returned.
		if owner.phase == PhaseHeld {
			if w, ok := resumable(); ok {
				return owner, w
			}
			return nil, nil
		}
		return owner, nil
	}
	if ts.Key != "" {
		for _, pd := range p.sortedPods() {
			if pd.phase == PhaseLinger && pd.tenant == ts.Tenant && pd.kind == ts.Kind && pd.key == ts.Key && free(pd) {
				return pd, nil
			}
		}
		for _, pd := range p.sortedPods() {
			if pd.phase == PhaseHeld && pd.tenant == ts.Tenant && pd.kind == ts.Kind && pd.key == ts.Key && free(pd) {
				if w, ok := resumable(); ok {
					return pd, w
				}
			}
		}
	}
	// A warm match can leave the only compatible idle pod for another
	// issue. Preserve it only if the expected task really arrived.
	if claim != nil && claim.matchedWarm && claim.hint != nil && claim.hint.ID == ts.ID && claim.hint.Key == ts.Key && claimedOn.phase == PhaseWarm && free(claimedOn) && p.ready(claimedOn, ts.Tenant, ts.Kind) {
		return claimedOn, nil
	}
	// An idle pod keeps the tenant's files and leaves the warm pods to
	// others.
	// When clean runtimes are enabled, a later clean task of the issue
	// must never inherit an unrelated key's files.
	if p.canReuseIdle(ts.Kind, p.shared(ts.Key)) {
		if pd := p.idlePod(ts.Tenant, ts.Kind, claimedOn); pd != nil {
			return pd, nil
		}
	}
	if w := p.warmPod(ts.Tenant, ts.Kind, claimedOn); w != nil {
		return w, nil
	}
	return nil, nil
}

func (p *Policy) canReuseIdle(kind Kind, shared bool) bool {
	return !p.clean(kind) && !(shared && p.cleanEnabled(kind))
}

func (p *Policy) ready(pd *podState, tenant string, kind Kind) bool {
	return p.matches(pd.id, kind) && (p.cfg.Ready == nil || p.cfg.Ready(pd.id, tenant, kind))
}

// idlePod is an idle pod of the tenant no other claim was made against:
// claimedOn when it is one, else the one idle the shortest time, so the
// others age out.
func (p *Policy) idlePod(tenant string, kind Kind, claimedOn *podState) *podState {
	var best *podState
	for _, pd := range p.sortedPods() {
		if pd.phase != PhaseIdle || pd.tenant != tenant || !p.ready(pd, tenant, kind) || !pd.tenants[tenant] || (pd.claim != nil && pd != claimedOn) {
			continue
		}
		if pd == claimedOn {
			return pd
		}
		if best == nil || pd.since.After(best.since) {
			best = pd
		}
	}
	return best
}

// warmPod is a warm pod registered for the tenant that no other claim was
// made against: claimedOn when it is one, else the earliest acquired.
func (p *Policy) warmPod(tenant string, kind Kind, claimedOn *podState) *podState {
	var best *podState
	for _, pd := range p.pods {
		if pd.phase != PhaseWarm || !pd.tenants[tenant] || !p.ready(pd, tenant, kind) || (pd.claim != nil && pd != claimedOn) {
			continue
		}
		if pd == claimedOn {
			return pd
		}
		if best == nil || pd.seq < best.seq {
			best = pd
		}
	}
	return best
}

// put places a task on a pod, which runs it from now on: a paused one is
// resumed, after giveWay, when set, is deleted to make room for it.
func (p *Policy) put(pd, giveWay *podState, ts *taskState) []Decision {
	var ds []Decision
	if giveWay != nil {
		ts.reclaimed = true
		ds = append(ds, p.delete(giveWay, Delete{Pod: giveWay.id, Reason: reasonGiveWay}))
	}
	paused := pd.phase.Paused()
	pd.tasks = append(pd.tasks, ts)
	// A claim may wait for a pod. Record placement order here and keep
	// it across siblings. Never use this logical time for a timeout.
	if paused {
		now := p.cfg.Now().UTC().Truncate(time.Microsecond)
		if !now.After(p.lastResume) {
			now = p.lastResume.Add(time.Microsecond)
		}
		p.lastResume, pd.since = now, now
	} else if pd.phase != PhaseRunning {
		pd.since = time.Time{}
	}
	pd.phase, pd.until = PhaseRunning, time.Time{}
	pd.tenant, pd.key = ts.Tenant, ts.Key
	if !p.clean(pd.kind) {
		pd.kind = ts.Kind
	}
	ts.pod, ts.waitingSince = pd, time.Time{}
	p.tasks[ts.ID] = ts
	ds = append(ds, Place{Task: ts.ID, Tenant: ts.Tenant, Pod: pd.id})
	if paused {
		p.livePods++
		ds = append(ds, Resume{Pod: pd.id})
	}
	return ds
}

// wait makes a task wait for a pod, from now.
func (p *Policy) wait(ts *taskState) {
	ts.pod = nil
	ts.waitingSince = p.cfg.Now()
	p.tasks[ts.ID] = ts
	p.waiting = append(p.waiting, ts)
}

// placeWaiting places the waiting tasks that a pod can take now, oldest
// first.
func (p *Policy) placeWaiting() []Decision {
	if len(p.waiting) == 0 {
		return nil
	}
	slices.SortStableFunc(p.waiting, func(a, b *taskState) int { return a.waitingSince.Compare(b.waitingSince) })
	var ds []Decision
	still := p.waiting[:0]
	for _, ts := range p.waiting {
		if ts.awaitCapacity {
			still = append(still, ts)
			continue
		}
		if pd, giveWay := p.placeFor(ts, nil); pd != nil {
			ds = append(ds, p.put(pd, giveWay, ts)...)
			continue
		}
		still = append(still, ts)
	}
	p.waiting = still
	return ds
}

func (p *Policy) shared(key string) bool {
	return key != "" && p.cfg.SharedKey != nil && p.cfg.SharedKey(key)
}

// sharedPod finds the oldest live owner, including while paused or resuming.
// Tenant and key are persisted on the pod independently of its tasks.
func (p *Policy) sharedPod(tenant string, kind Kind, key string) *podState {
	if !p.shared(key) {
		return nil
	}
	var owner *podState
	for _, pd := range p.pods {
		if p.same(pd.kind, kind) && pd.tenant == tenant && pd.key == key && (owner == nil || pd.seq < owner.seq) {
			owner = pd
		}
	}
	return owner
}

// OwnsHandoff checks a restored placement against the same issue owner that
// placeFor would use. A clean owner keeps its kind across a pool follow-up.
func (p *Policy) OwnsHandoff(pod string, task Task) bool {
	pd := p.pods[pod]
	if pd == nil || pd.phase != PhaseRunning {
		return false
	}
	if p.shared(task.Key) {
		return p.sharedPod(task.Tenant, task.Kind, task.Key) == pd
	}
	return pd.tenant == task.Tenant && pd.key == task.Key && pd.kind == task.Kind
}

// RestoreSibling attaches another durable placement to a restored pod.
func (p *Policy) RestoreSibling(pod string, t Task, started bool) {
	pd := p.pods[pod]
	ts := &taskState{Task: t, started: started, pod: pd}
	pd.tasks = append(pd.tasks, ts)
	p.tasks[t.ID] = ts
}
