package sandbox

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Metadata keys the manager puts on its sandboxes in the sandbox service.
const (
	remoteInstanceKey = "sandbox-manager/instance"
	remoteNonceKey    = "sandbox-manager/nonce"
	// RemoteTaskKey names the task the sandbox runs, for the sandbox
	// gateway, which resolves a caller's address to its sandbox.
	RemoteTaskKey = "sandbox-manager/task"
)

// RemoteConfig configures a RemoteService.
type RemoteConfig struct {
	partitioned bool
	// Fenced requires the service barrier and revision-checked transitions.
	Fenced     bool
	LeaderTerm func() int64
	// Journal is required for remote HA. The production command supplies
	// its fenced dispatch store. Standalone services can run without HA.
	Journal CreateJournal
	// TaskSlots overrides the daemon capacity. Zero defaults to one.
	TaskSlots int
	// URL is the sandbox service's lifecycle API, http://host:port.
	URL string
	// APIKey is the manager's client key there.
	ServiceTicket string
	// Runtime is the sandbox service's runtime for the manager's pods: the
	// stock daemon, started when the sandbox binds the pod (start: on_bind),
	// with the pod token and its task slots (MaxTasksEnv) from the create's env.
	Runtime string
	// Instance names this manager's sandboxes in their metadata, so two
	// managers sharing a client key never take each other's.
	Instance string
	// TicketKey derives each pod token from a nonce kept in the sandbox's
	// metadata, so a restarted manager knows its pods' tokens again.
	TicketKey []byte
	MaxPods   int
	WarmPods  int
	// StartTimeout bounds create to successful daemon registration.
	StartTimeout time.Duration
	Notify       Notifier
	Audit        AuditWriter
	Log          *slog.Logger
	Now          func() time.Time
	HTTP         *http.Client
	// PollInterval is how often the sandboxes are listed. Zero means one second.
	PollInterval time.Duration
}

// RemoteService is the sandbox service as a client of the sandbox-service
// API: a pod here is a sandbox there, whose ID outlives its Kubernetes pods.
// Create hands out a ready sandbox (its daemon has called the manager),
// Delete deletes it, Pause and Resume keep its files across a time with no
// pod. Each held sandbox is wanted running or paused; every listing brings
// it there, asking the service again when nothing is on its way, so a call
// a restart cut off is made again and a pause or resume the service gave up
// on is reported lost.
type RemoteService struct {
	term string // immutable after adoption
	// A sandbox can fail after an accepted create, before registration.
	// Throttle this loop separately from lifecycle API failures.
	startRetry Retry
	cfg        RemoteConfig
	log        *slog.Logger

	mu        sync.Mutex
	pods      map[PodID]*remotePod
	tickets   map[string]PodID
	seq       uint64
	wantUntil time.Time
	// wanted is how many ready pods the caller's work in sight wants
	// (Want), beyond which free pods are spares.
	wanted          int
	problem         string
	retries         map[string]Retry
	pendingNonce    string
	pendingSlots    int
	ramp            int
	operationErrors map[string]int
	prunedTotal     int
	failures        []Failure
	failureCounts   map[FailureKind]int
	creating        int
	deleting        map[PodID]bool
}

type remotePod struct {
	expectedResumes int
	retryTopUp      bool
	retryUntil      time.Time

	id        PodID
	ticket    string
	seq       uint64
	state     PodState
	createdAt time.Time
	readyAt   time.Time
	lastSeen  time.Time
	lostAt    time.Time
	reason    string
	// lifetime is how long the service gave the sandbox at its create; each
	// resume renews it for as long.
	lifetime time.Duration
	// gen is the sandbox's latest generation listed; serveGen is the first
	// that may serve once resumed (set by a pause to the one after it).
	gen, serveGen int
	revision      string
	// askedAt is when the service was first called for the pause or resume
	// under way (zero while a resume waits for the pause before it), and
	// calledAt when it was last called: a listing within askAgain of the
	// call may predate it, so it does not call again. A resume's start
	// timeout counts from askedAt.
	askedAt, calledAt time.Time
	transition        Retry
	// ranSince is the service's time of the transition the sandbox was last
	// listed running at outside a pause: a pause failure listed with it is
	// an earlier pause's.
	ranSince time.Time
	// after is the pausing pod whose room a resume waits for: the budget
	// had no room for it, and that pod's pause frees one.
	after PodID
	// A returning donor can wait on a second release before its own
	// pause has completed. Until then its physical pod is still live.
	stillPausing bool
}

// pauseGaveWay reports whether a listing shows the sandbox back running
// from a pause, failed or cancelled, since it last ran: a reason an earlier
// pause left, listed before this one landed, does not count.
func (pd *remotePod) pauseGaveWay(sb remoteSandbox) bool {
	if sb.Status.State != remoteRunning || (sb.Status.Reason != remotePauseFailed && sb.Status.Reason != remotePauseCancelled) {
		return false
	}
	at := sb.Status.LastTransitionAt
	return at.IsZero() || at.After(pd.ranSince)
}

// NewRemote returns a remote sandbox service with no pods. Run starts it.
func NewRemote(cfg RemoteConfig) (*RemoteService, error) {
	switch {
	case cfg.URL == "" || cfg.ServiceTicket == "" || cfg.Runtime == "":
		return nil, errors.New("the sandbox service needs its URL, the manager's API key and a runtime")
	case len(cfg.TicketKey) < 16:
		return nil, errors.New("the sandbox service needs a key to derive pod tokens")
	case cfg.WarmPods < 0 || cfg.MaxPods < 0 || (cfg.MaxPods > 0 && cfg.WarmPods > cfg.MaxPods):
		return nil, errors.New("warm pods must be between 0 and the most pods")
	}
	if cfg.MaxPods == 0 {
		cfg.MaxPods = DefaultMaxPods
	}
	if cfg.StartTimeout == 0 {
		cfg.StartTimeout = DefaultStartTimeout
	}
	if cfg.Instance == "" {
		cfg.Instance = "sandbox-manager"
	}
	if cfg.Fenced && (strings.TrimSpace(cfg.Instance) != cfg.Instance || len(cfg.Instance) > 1024 || strings.ContainsAny(cfg.Instance, "\r\n")) {
		return nil, errors.New("invalid sandbox service instance for fenced requests")
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HTTP == nil {
		cfg.HTTP = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.Fenced {
		// Never redirect a conditional mutation to an unguarded endpoint.
		client := *cfg.HTTP
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		cfg.HTTP = &client
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	return &RemoteService{cfg: cfg, log: cfg.Log, pods: map[PodID]*remotePod{}, deleting: map[PodID]bool{}, tickets: map[string]PodID{},
		retries: map[string]Retry{}, operationErrors: map[string]int{}, failureCounts: map[FailureKind]int{}}, nil
}

func (r *RemoteService) MaxPods() int { return r.cfg.MaxPods }

func (r *RemoteService) StartTimeout() time.Duration { return r.cfg.StartTimeout }

func (r *RemoteService) ticketFor(nonce string) string {
	m := hmac.New(sha256.New, r.cfg.TicketKey)
	m.Write([]byte("pod-token\x00" + nonce))
	return podTicketPrefix + hex.EncodeToString(m.Sum(nil))
}

// ---- the API ---------------------------------------------------------------

// The sandbox service's states, and the reasons a sandbox carries back to
// Running when a pause gives way.
const (
	remoteRunning  = "Running"
	remotePausing  = "Pausing"
	remotePaused   = "Paused"
	remoteResuming = "Resuming"
	remoteFailed   = "Failed"
	remoteStopping = "Stopping"

	remotePauseFailed    = "PAUSE_FAILED"
	remotePauseCancelled = "PAUSE_CANCELLED"
)

type remoteSandbox struct {
	ID     string `json:"id"`
	Status struct {
		State   string `json:"state"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
		// LastTransitionAt is when the state last changed, on the
		// service's clock.
		LastTransitionAt time.Time `json:"lastTransitionAt"`
	} `json:"status"`
	Metadata   map[string]string `json:"metadata"`
	Extensions map[string]string `json:"extensions"`
	CreatedAt  time.Time         `json:"createdAt"`
	ExpiresAt  time.Time         `json:"expiresAt"`
}

// generation is the number of the sandbox's incarnation, 0 when not said.
func (sb remoteSandbox) generation() int {
	n, _ := strconv.Atoi(sb.Extensions["generation"])
	return n
}

// lifetime is how long the service gave the sandbox at its create.
func (sb remoteSandbox) lifetime() time.Duration {
	if sb.ExpiresAt.IsZero() || sb.CreatedAt.IsZero() {
		return 0
	}
	return sb.ExpiresAt.Sub(sb.CreatedAt)
}

// why is the sandbox's status in words, for a pod reported lost: the
// service's message, which members may read, else fallback with its reason.
func (sb remoteSandbox) why(fallback string) string {
	switch {
	case sb.Status.Message != "":
		return sb.Status.Message
	case sb.Status.Reason != "":
		return fallback + " (" + sb.Status.Reason + ")"
	}
	return fallback
}

func (r *RemoteService) call(ctx context.Context, method, path string, body any, hdr map[string]string, out any) (code int, err error) {
	defer func() {
		if err == nil || method == http.MethodGet || path == "/sandboxes" {
			return
		}
		op := "metadata"
		switch {
		case method == http.MethodDelete:
			if code == 404 {
				return
			}
			op = "delete"
		case strings.HasSuffix(path, "/resume"):
			op = "resume"
		case strings.HasSuffix(path, "/pause"):
			op = "pause"
		case strings.HasSuffix(path, "/renew-expiration"):
			op = "renew"
		}
		defer r.lock()()
		r.operationErrors[op]++
	}()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	prefix := "/v1"
	fenced := r.cfg.Fenced && method != http.MethodGet
	if fenced {
		if r.term == "" {
			return 0, errors.New("sandbox service barrier not established")
		}
		prefix += "/fenced"
	}
	req, err := http.NewRequestWithContext(ctx, method, r.cfg.URL+prefix+path, rd)
	if err != nil {
		return 0, err
	}
	req.Header.Set("OPEN-SANDBOX-API-KEY", r.cfg.ServiceTicket)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	if fenced {
		req.Header.Set("X-Sandbox-Scope", r.cfg.Instance)
		req.Header.Set("X-Sandbox-Term", r.term)
		if path != "/barrier" {
			req.Header.Set("X-Sandbox-Runtime", r.cfg.Runtime)
		}
	}
	resp, err := r.cfg.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if fenced && path == "/sandboxes" && resp.StatusCode == http.StatusGone {
		var e struct{ Code string }
		if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&e) == nil && e.Code == "CREATE_GONE" {
			return resp.StatusCode, errCreateGone
		}
	}
	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, &serviceError{resp.StatusCode, resp.Header.Get("Retry-After")}
	}
	if out != nil {
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		if err != nil || json.Unmarshal(raw, out) != nil {
			return resp.StatusCode, errors.New("invalid sandbox service response")
		}
	}
	return resp.StatusCode, nil
}

// list returns this manager's sandboxes that have not ended.
func (r *RemoteService) list(ctx context.Context) (map[string]remoteSandbox, error) {
	// The service paginates by offset, so inserts and removals can move
	// rows across a page boundary while we walk it.
	for range 3 {
		rows, err := r.listPages(ctx)
		if !errors.Is(err, errPagesChanged) {
			return rows, err
		}
	}
	return nil, errPagesChanged
}

var errPagesChanged = errors.New("sandbox list changed during pagination")

func (r *RemoteService) listPages(ctx context.Context) (map[string]remoteSandbox, error) {
	var total *int
	filter := url.QueryEscape(url.Values{remoteInstanceKey: {r.cfg.Instance}}.Encode())
	out := map[string]remoteSandbox{}
	for page := 1; ; page++ {
		var resp struct {
			Items      []remoteSandbox `json:"items"`
			Pagination struct {
				TotalItems  *int `json:"totalItems"`
				HasNextPage bool `json:"hasNextPage"`
			} `json:"pagination"`
		}
		if _, err := r.call(ctx, http.MethodGet, "/sandboxes?pageSize=200&page="+strconv.Itoa(page)+"&metadata="+filter, nil, nil, &resp); err != nil {
			return nil, err
		}
		if resp.Items == nil {
			return nil, errors.New("missing sandbox list")
		}
		if n := resp.Pagination.TotalItems; n != nil {
			if total != nil && *n != *total {
				return nil, errPagesChanged
			}
			total = n
		}
		if len(resp.Items) == 0 && resp.Pagination.HasNextPage {
			return nil, errPagesChanged
		}
		for _, sb := range resp.Items {
			if _, dup := out[sb.ID]; dup || sb.ID == "" {
				return nil, errPagesChanged
			}
			out[sb.ID] = sb
		}
		if !resp.Pagination.HasNextPage {
			if total != nil && len(out) != *total {
				return nil, errPagesChanged
			}
			return out, nil
		}
	}
}

// Even stable totals cannot exclude a simultaneous insert and removal.
// Only a client-scoped GET returning 404 establishes that a known ID is
// gone. GET has no metadata filter, so verify ownership before using it.
func (r *RemoteService) reconcileList(ctx context.Context, known map[PodID]string, memberOnly bool) (map[string]remoteSandbox, error) {
	rows, err := r.list(ctx)
	if err != nil {
		return nil, err
	}
	for id, runtime := range known {
		sb, listed := rows[string(id)]
		if !listed {
			code, err := r.call(ctx, http.MethodGet, "/sandboxes/"+url.PathEscape(string(id)), nil, nil, &sb)
			if code == http.StatusNotFound {
				continue
			}
			if err != nil {
				return nil, err
			}
			rows[string(id)] = sb
		}
		if sb.ID != string(id) || (runtime != "" && sb.Extensions["runtime"] != runtime && (r.cfg.partitioned || sb.Extensions["runtime"] != "")) {
			return nil, fmt.Errorf("sandbox %s does not match recorded route %s", id, runtime)
		}
	}
	for id, sb := range rows {
		if memberOnly && !r.owns(sb) {
			delete(rows, id)
			continue
		}
		if r.cfg.Fenced && !sb.validFence() {
			return nil, fmt.Errorf("sandbox %s lacks a valid lifecycle revision, generation or runtime", id)
		}
		if sb.Metadata[remoteInstanceKey] != r.cfg.Instance || sb.Status.State == "" || sb.Metadata[remoteNonceKey] == "" {
			return nil, fmt.Errorf("sandbox %s lacks matching instance, nonce or status", id)
		}
	}
	return rows, nil
}

func (r *RemoteService) listHeld(ctx context.Context, held []Held) (map[string]remoteSandbox, error) {
	known := make(map[PodID]string, len(held))
	for _, h := range held {
		known[h.ID] = h.Runtime
	}
	return r.reconcileList(ctx, known, false)
}

func (r *RemoteService) owns(sb remoteSandbox) bool {
	rt := sb.Extensions["runtime"]
	return rt == r.cfg.Runtime || (!r.cfg.partitioned && rt == "")
}

// CreateJournal bridges the interval between sending a create and
// learning its sandbox ID, including across changes of leadership.
type CreateJournal interface {
	PendingCreates(ctx context.Context, instance string) (map[string]string, error)
	SetCreate(ctx context.Context, instance, runtime, intent string, resolved bool) error
}

// The nonce and the original slot count reconstruct the entire request.
// The ticket is derived from the unchanged payload key, never persisted.
func (r *RemoteService) recordCreate(ctx context.Context, nonce string, slots int, resolved bool) error {
	if r.cfg.Journal == nil {
		return nil
	}
	return r.cfg.Journal.SetCreate(ctx, r.cfg.Instance, r.cfg.Runtime, nonce+":"+strconv.Itoa(slots), resolved)
}

func (r *RemoteService) restoreCreates(ctx context.Context, members map[string]*RemoteService) error {
	if r.cfg.Journal == nil {
		return nil
	}
	pending, err := r.cfg.Journal.PendingCreates(ctx, r.cfg.Instance)
	if err != nil {
		return err
	}
	for runtime, intent := range pending {
		member := members[runtime]
		if member == nil {
			return fmt.Errorf("pending create for removed runtime %q; restore and drain it first", runtime)
		}
		nonce, raw, _ := strings.Cut(intent, ":")
		slots, err := strconv.Atoi(raw)
		if err != nil || slots < 1 || nonce == "" {
			return fmt.Errorf("invalid create reservation for runtime %q", runtime)
		}
		member.mu.Lock()
		member.pendingNonce, member.pendingSlots = nonce, slots
		member.mu.Unlock()
	}
	return nil
}

func (r *RemoteService) create(ctx context.Context) bool {
	unlock := r.lock()
	if r.pendingNonce == "" {
		r.pendingNonce = randomHex(16)
		r.pendingSlots = max(1, r.cfg.TaskSlots)
	}
	nonce, slots := r.pendingNonce, r.pendingSlots
	unlock()
	ticket := r.ticketFor(nonce)
	body := map[string]any{
		"extensions": map[string]any{"runtime": r.cfg.Runtime},
		"env":        map[string]string{PodTicketEnv: ticket, MaxTasksEnv: strconv.Itoa(slots)},
		"metadata":   map[string]string{remoteInstanceKey: r.cfg.Instance, remoteNonceKey: nonce},
	}
	var sb remoteSandbox
	err := r.recordCreate(ctx, nonce, slots, false)
	if err == nil {
		_, err = r.call(ctx, http.MethodPost, "/sandboxes", body, map[string]string{"Idempotency-Key": nonce}, &sb)
	}
	if errors.Is(err, errCreateGone) {
		err = r.recordCreate(ctx, nonce, slots, true)
		if err == nil {
			defer r.lock()()
			r.creating--
			r.pendingNonce = ""
			delete(r.retries, "create")
			return false
		}
	}
	if err == nil && r.cfg.Fenced && !sb.validFence() {
		err = errors.New("create missing lifecycle fence")
	}
	if err == nil && (r.cfg.partitioned || r.cfg.Journal != nil) && (!r.owns(sb) || sb.Metadata[remoteInstanceKey] != r.cfg.Instance || sb.Metadata[remoteNonceKey] != nonce) {
		err = errors.New("create returned a different sandbox identity")
	}
	if err == nil && r.cfg.Journal != nil && sb.Status.State == "" {
		err = errors.New("create returned no state")
	}
	if err == nil && sb.ID == "" {
		err = errors.New("create returned no sandbox ID")
	}
	if err == nil {
		err = r.recordCreate(ctx, nonce, slots, true)
	}
	defer r.lock()()
	r.creating--
	if err != nil {
		r.failedLocked("create", err)
		return false
	}
	r.createdLocked(sb, ticket)
	return true
}

func (r *RemoteService) createdLocked(sb remoteSandbox, ticket string) {
	delete(r.retries, "create")
	r.pendingNonce = ""
	r.seq++
	id := PodID(sb.ID)
	// The accepted sandbox starts at generation zero until its first bind.
	r.pods[id] = &remotePod{id: id, ticket: ticket, seq: r.seq, state: PodStarting, createdAt: r.cfg.Now(),
		revision: sb.Extensions["revision"], lifetime: sb.lifetime(), gen: max(1, sb.generation())}
	r.tickets[ticket] = id
	r.log.Info("pod requested", "pod", id)
}

func (r *RemoteService) lock() (unlock func()) {
	r.mu.Lock()
	return func() { r.mu.Unlock() }
}

func (r *RemoteService) failLocked(f Failure) {
	r.failures = append(r.failures, f)
	if len(r.failures) > keptFailures {
		r.failures = r.failures[len(r.failures)-keptFailures:]
	}
	r.failureCounts[f.Kind]++
}

// Run follows the sandboxes, times out those whose daemon does not call,
// brings each held one to the state it is wanted in, and keeps the warm
// ones, until ctx ends.
func (r *RemoteService) Run(ctx context.Context) {
	t := time.NewTicker(r.cfg.PollInterval)
	defer t.Stop()
	for {
		r.tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// step is what a listing leaves to do for one pod once the lock is let go.
type step int

const (
	stepNone step = iota
	// stepPause and stepResume ask the service again: the sandbox is not in
	// the state it is wanted in and nothing is on its way there.
	stepPause
	stepResume
	// stepLose reports a held pod lost and deletes its sandbox.
	stepLose
	// stepDrop deletes the sandbox of a pod no one held.
	stepDrop
)

func (r *RemoteService) tick(ctx context.Context) {
	r.mu.Lock()
	// Only retire deletions already pending before this list started.
	known := make(map[PodID]string)
	for id, pd := range r.pods {
		if pd.state != PodLost {
			known[id] = r.cfg.Runtime
		}
	}
	var checking []PodID
	for id := range r.deleting {
		checking = append(checking, id)
		known[id] = r.cfg.Runtime
	}
	nonce, slots := r.pendingNonce, r.pendingSlots
	cooling := r.cfg.Now().Before(r.retries["list"].Until)
	r.mu.Unlock()
	if cooling {
		return
	}
	remote, err := r.reconcileList(ctx, known, true)
	var committed remoteSandbox
	if err == nil && nonce != "" {
		for _, sb := range remote {
			if sb.Metadata[remoteNonceKey] == nonce {
				committed = sb
				err = r.recordCreate(ctx, nonce, slots, true)
				break
			}
		}
	}
	if err != nil {
		defer r.lock()()
		r.failedLocked("list", err)
		return
	}
	now := r.cfg.Now()
	type todo struct {
		id            PodID
		step          step
		why, revision string
	}
	var todos []todo
	unlock := r.lock()
	delete(r.retries, "list")
	for _, id := range checking {
		if sb, ok := remote[string(id)]; !ok {
			delete(r.deleting, id)
		} else if sb.Status.State != remoteStopping {
			todos = append(todos, todo{id: id, step: stepDrop})
		}
	}
	// A timed-out POST may already have committed. Reconcile even if demand fell.
	if committed.ID != "" {
		r.createdLocked(committed, r.ticketFor(nonce))
	}
	// A previous leader's unheld create can become visible after Adopt.
	// Retire it like an adoption spare, before deciding on resumes or
	// replacements. Never offer an unknown sandbox to a task.
	for key, sb := range remote {
		id := PodID(key)
		if pd := r.pods[id]; r.deleting[id] || (pd != nil && pd.state != PodLost) {
			continue
		}
		if sb.Status.State != remotePaused {
			r.retireLocked(id)
		}
		if sb.Status.State != remoteStopping {
			todos = append(todos, todo{id: id, step: stepDrop})
		}
	}
	for _, pd := range r.pods {
		if pd.state == PodLost {
			if now.Sub(pd.lostAt) > DefaultLostRetention {
				delete(r.pods, pd.id)
				r.prunedTotal++
			}
			continue
		}
		_, ok := remote[string(pd.id)]
		if !ok && pd.state == PodStarting && now.Sub(pd.createdAt) < 5*time.Second {
			continue // a create the list may not show yet
		}
		st, why := r.followLocked(pd, remote, now)
		if st != stepNone {
			todos = append(todos, todo{pd.id, st, why, pd.revision})
		}
	}
	// Top up: the warm count, or as many as the work in sight wants (Want),
	// plus one while a Create found none. A create binds one of the
	// service's warm pods, so a burst gets its pods in one listing. Paused
	// pods run no pod, so they take no room.
	want := max(r.cfg.WarmPods, r.wanted)
	if now.Before(r.wantUntil) {
		want++
	}
	ready, live, waiting, expected := 0, 0, 0, 0
	var free []*remotePod
	for _, pd := range r.pods {
		// Pausing and resuming pods already count toward live.
		// A failed listing cannot authorize a resume. Give the core
		// a bounded retry window starting with the first good listing.
		if pd.retryTopUp && pd.retryUntil.IsZero() {
			pd.retryUntil = now.Add(r.cfg.StartTimeout)
		}
		if (pd.expectedResumes > 0 || pd.retryTopUp && now.Before(pd.retryUntil)) && pd.state == PodPaused {
			expected++
		}
		if pd.state == PodStarting || pd.state == PodFree {
			ready++
		}
		if pd.state == PodFree {
			free = append(free, pd)
		}
		if pd.state == PodResuming && pd.askedAt.IsZero() && remote[string(pd.id)].Status.State == remotePaused {
			waiting++
		}
		if pd.state != PodLost && pd.state != PodPaused {
			live++
		}
	}
	// Let the spares a burst left go, newest first, once free a while.
	sort.Slice(free, func(i, j int) bool { return free[i].readyAt.After(free[j].readyAt) })
	yield := r.sparesToYieldLocked()
	for _, pd := range free {
		if yield > 0 {
			yield--
		} else if ready <= want || now.Sub(pd.readyAt) < spareGrace {
			continue
		}
		r.retireLocked(pd.id)
		delete(r.pods, pd.id)
		delete(r.tickets, pd.ticket)
		ready--
		live--
		todos = append(todos, todo{id: pd.id, step: stepDrop})
		r.log.Info("spare pod deleted", "pod", pd.id)
	}
	toCreate := 0
	for ready+r.creating+toCreate < want && live+expected+len(r.deleting)+r.creating+toCreate < r.cfg.MaxPods {
		toCreate++
	}
	// The first POST replays the outstanding key, even if demand fell.
	// Its reservation transfers to creating under this lock.
	// Restored resumes that have not been sent wait behind that reservation.
	if r.pendingNonce != "" && live-waiting+len(r.deleting) < r.cfg.MaxPods {
		toCreate = max(1, toCreate)
	}
	switch {
	case now.Before(r.retries["create"].Until) || now.Before(r.startRetry.Until):
		toCreate = 0
	case r.ramp > 0 && toCreate > r.ramp:
		toCreate = r.ramp
		r.ramp++
	case toCreate > 0:
		r.ramp = 0
	}
	r.creating += toCreate
	unlock()
	for _, t := range todos {
		switch t.step {
		case stepLose:
			if r.cfg.Notify != nil {
				r.cfg.Notify.Lost(t.id, t.why)
			}
			r.deleteRemote(ctx, t.id)
		case stepDrop:
			r.deleteRemote(ctx, t.id)
		case stepPause:
			if err := r.pauseRemote(ctx, t.id, t.revision); err != nil {
				r.pauseRefused(ctx, t.id, err)
			}
		case stepResume:
			r.resumeRemote(ctx, t.id, t.revision)
		}
	}
	for i := 0; i < toCreate; i++ {
		if !r.create(ctx) {
			defer r.lock()()
			r.creating -= toCreate - i - 1
			break
		}
	}
}

// followLocked reconciles a pod with the listing. Callers hold r.mu.
func (r *RemoteService) followLocked(pd *remotePod, remote map[string]remoteSandbox, now time.Time) (step, string) {
	sb, ok := remote[string(pd.id)]
	state := sb.Status.State
	if ok {
		pd.gen = max(pd.gen, sb.generation())
		pd.revision = sb.Extensions["revision"]
		if pd.lifetime == 0 {
			pd.lifetime = sb.lifetime()
		}
		if state == remoteResuming && pd.state == PodResuming && pd.transition.Attempts > 0 {
			pd.transition = Retry{}
			pd.askedAt = now
		}
		if state == remoteRunning && (pd.state == PodStarting || pd.state == PodFree || pd.state == PodHeld) {
			pd.ranSince = sb.Status.LastTransitionAt
		}
	}
	if !ok || state == remoteFailed || state == remoteStopping {
		why := "the sandbox ended"
		if ok {
			why = sb.why(why)
		}
		if pd.state == PodPaused {
			// Its hold ran out in the service (paused_ttl, expiry): nothing
			// ran there.
			r.loseLocked(pd, "the paused sandbox ended: "+why, now)
			r.log.Info("paused sandbox ended", "pod", pd.id, "why", why)
			return stepLose, "the paused sandbox ended: " + why
		}
		f := Failure{At: now, Pod: pd.id, Phase: PhaseRun, Kind: FailDeleted, What: why, Advice: adviceRunAgain}
		if pd.state == PodStarting || pd.state == PodResuming {
			if sb.Status.Reason == "NO_CAPACITY" {
				f.Kind = FailUnschedulable
			}
			if pd.state == PodStarting {
				r.startFailedLocked(now)
			}
			f.Phase = PhaseStart
		}
		r.failLocked(f)
		held := pd.state.Holds()
		r.loseLocked(pd, why, now)
		if held {
			return stepLose, why
		}
		return stepDrop, ""
	}
	switch pd.state {
	case PodStarting:
		pd.reason = "waiting for sandbox capacity and daemon connection"
		if !pd.lastSeen.IsZero() {
			pd.reason = "waiting for daemon registration"
		}
		if now.Sub(pd.createdAt) > r.cfg.StartTimeout {
			f := Failure{At: now, Pod: pd.id, Phase: PhaseStart, Kind: FailStartTimeout,
				What: fmt.Sprintf("pod %s did not start within %s (sandbox %s)", pd.id, r.cfg.StartTimeout, state), Advice: adviceStartCheck}
			r.failLocked(f)
			r.problem = f.String()
			r.startFailedLocked(now)
			r.loseLocked(pd, f.String(), now)
			return stepDrop, ""
		}
	case PodHeld:
		if state == remotePausing || state == remotePaused {
			// The service paused it on its own (an idle policy on the
			// manager's runtime): its pod and whatever ran there are gone.
			why := sb.why("the sandbox service paused the sandbox")
			r.loseLocked(pd, why, now)
			return stepLose, why
		}
	case PodPausing:
		switch {
		case state == remotePaused:
			pd.state = PodPaused
			r.log.Info("pod paused", "pod", pd.id, "after", now.Sub(pd.askedAt).Round(time.Millisecond).String())
		case pd.pauseGaveWay(sb):
			why := "the sandbox could not be paused: " + sb.why("the pause failed")
			r.loseLocked(pd, why, now)
			return stepLose, why
		case state == remoteRunning && now.Sub(pd.calledAt) > askAgain && !now.Before(pd.transition.Until):
			pd.calledAt = now
			return stepPause, ""
		}
	case PodPaused:
		if state == remoteRunning || state == remoteResuming {
			// Resumed by someone else: wanted paused, so paused again.
			pd.state, pd.askedAt = PodPausing, now
			if state == remoteRunning {
				pd.calledAt = now
				return stepPause, ""
			}
		}
	case PodResuming:
		if state == remotePaused {
			pd.stillPausing = false
		}
		switch {
		case state == remoteRunning && (pd.gen >= pd.serveGen || pd.pauseGaveWay(sb)):
			// A new incarnation runs, or the pause never happened and the
			// one before still does: either way, files intact.
			pd.transition = Retry{}
			pd.after, pd.stillPausing = "", false
			pd.state, pd.serveGen, pd.readyAt = PodHeld, pd.gen, now
			r.log.Info("pod resumed", "pod", pd.id, "generation", pd.gen)
		case r.cfg.Fenced && state == remoteRunning && pd.askedAt.IsZero() && now.Sub(pd.calledAt) > askAgain:
			// The task returned during a pause whose POST was lost or
			// rejected. Finish that pause before serving another generation.
			pd.calledAt = now
			return stepPause, ""
		case pd.transition.Attempts == 0 && !pd.askedAt.IsZero() && now.Sub(pd.askedAt) > r.cfg.StartTimeout:
			why := fmt.Sprintf("the sandbox did not resume within %s (sandbox %s)", r.cfg.StartTimeout, state)
			r.failLocked(Failure{At: now, Pod: pd.id, Phase: PhaseStart, Kind: FailStartTimeout, What: why, Advice: adviceStartCheck})
			r.loseLocked(pd, why, now)
			return stepLose, why
		case state == remotePaused && sb.Status.Reason != "":
			why := "the sandbox could not be resumed: " + sb.why("the resume failed")
			r.failLocked(Failure{At: now, Pod: pd.id, Phase: PhaseStart, Kind: FailResume, What: why, Advice: adviceRunAgain})
			r.loseLocked(pd, why, now)
			return stepLose, why
		case state == remotePaused && !r.resumeFitsLocked(pd, remote):
		// On adoption another live sandbox can still be giving way.
		case state == remotePaused && now.Sub(pd.calledAt) > askAgain && !now.Before(pd.transition.Until):
			pd.after = ""
			if pd.askedAt.IsZero() {
				pd.askedAt = now
			}
			pd.calledAt = now
			return stepResume, ""
		}
	}
	return stepNone, ""
}

func (r *RemoteService) startFailedLocked(now time.Time) {
	r.startRetry.Until = now.Add(min(time.Minute, 2*time.Second<<min(5, r.startRetry.Attempts)))
	r.startRetry.Attempts++
	r.ramp = 1
}

func (r *RemoteService) loseLocked(pd *remotePod, why string, now time.Time) {
	r.retireLocked(pd.id)
	pd.state, pd.lostAt, pd.reason, pd.after = PodLost, now, why, ""
	delete(r.tickets, pd.ticket)
}

// DELETE is asynchronous. A retiring sandbox keeps its slot until GET confirms removal.
func (r *RemoteService) retireLocked(id PodID) {
	r.deleting[id] = true
}

func (r *RemoteService) deleteRemote(ctx context.Context, id PodID) {
	code, err := r.call(ctx, http.MethodDelete, "/sandboxes/"+url.PathEscape(string(id)), nil, nil, nil)
	if err != nil && code != http.StatusNotFound {
		r.log.Warn("delete sandbox", "pod", id, "error", err.Error())
	}
}

// Keep a retry local to its sandbox. A refused request to resume is
// different from a resume accepted but taking too long to start.
func (r *RemoteService) retryTransition(id PodID, state PodState, op string, err error) {
	defer r.lock()()
	if pd := r.pods[id]; pd != nil && pd.state == state {
		pd.transition = nextRetry(r.cfg.Now(), op, pd.transition, err)
	}
}

// pauseRemote asks the service to pause a sandbox. A refusal (the runtime
// keeps no snapshot, the sandbox is in no state to pause) is returned; a
// failed call is left to the next listing, which asks again.
func (r *RemoteService) pauseRemote(ctx context.Context, id PodID, revision string) error {
	code, err := r.call(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(string(id))+"/pause", nil, r.transitionHeaders(revision), nil)
	if err == nil {
		return nil
	}
	if r.cfg.Fenced && code == http.StatusPreconditionFailed {
		// A daemon may register before the first listing of Running.
		// Reconcile on the next poll, never resend with a guessed revision.
		defer r.lock()()
		if pd := r.pods[id]; pd != nil && pd.revision == revision && (pd.state == PodPausing || pd.state == PodResuming && pd.askedAt.IsZero()) {
			pd.calledAt = time.Time{}
		}
		return nil
	}
	if code/100 == 4 && code != 429 && code != 408 {
		return err
	}
	r.retryTransition(id, PodPausing, "pause", err)
	r.log.Warn("pause sandbox; asked again at the next listing", "pod", id, "error", err.Error())
	return nil
}

// pauseRefused loses a pod whose pause, asked again, the service refused,
// as one whose pause it gave up on: its sandbox runs and cannot be paused.
func (r *RemoteService) pauseRefused(ctx context.Context, id PodID, err error) {
	why := "the sandbox could not be paused: " + err.Error()
	unlock := r.lock()
	pd := r.pods[id]
	if pd == nil || pd.state != PodPausing {
		unlock()
		return
	}
	r.loseLocked(pd, why, r.cfg.Now())
	unlock()
	if r.cfg.Notify != nil {
		r.cfg.Notify.Lost(id, why)
	}
	r.deleteRemote(ctx, id)
}

// resumeRemote asks the service to resume a sandbox and renews its expiry
// for the lifetime it was created with, so a key in use is never cut off
// mid-task. A failed call is left to the next listing: one the service
// refuses because the sandbox is still pausing included.
func (r *RemoteService) resumeRemote(ctx context.Context, id PodID, revision string) {
	if code, err := r.call(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(string(id))+"/resume", nil, r.transitionHeaders(revision), nil); err != nil {
		if code == 0 || code == 429 || code == 408 || code >= 500 {
			r.retryTransition(id, PodResuming, "resume", err)
		}
		r.log.Info("resume sandbox; asked again at the next listing", "pod", id, "error", err.Error())
		return
	}
	unlock := r.lock()
	life := time.Duration(0)
	if pd := r.pods[id]; pd != nil {
		life = pd.lifetime
		if pd.transition.Attempts > 0 {
			pd.transition = Retry{}
			pd.askedAt = r.cfg.Now()
		}
	}
	unlock()
	if life <= 0 {
		return
	}
	at := r.cfg.Now().Add(life).UTC().Format(time.RFC3339Nano)
	if _, err := r.call(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(string(id))+"/renew-expiration", map[string]string{"expiresAt": at}, nil, nil); err != nil {
		r.log.Warn("renew the sandbox's expiry", "pod", id, "error", err.Error())
	}
}

// Authenticate verifies identity only. Registration establishes readiness.
func (r *RemoteService) Authenticate(ticket string) (PodID, bool) {
	defer r.lock()()
	id, ok := r.tickets[ticket]
	if !ok {
		return "", false
	}
	pd := r.pods[id]
	if pd == nil || pd.state == PodLost {
		return "", false
	}
	now := r.cfg.Now()
	pd.lastSeen = now
	return id, true
}

// Registered promotes a pod only after its daemon registered a runtime.
func (r *RemoteService) Registered(id PodID) {
	defer r.lock()()
	pd := r.pods[id]
	if pd == nil {
		return
	}
	now := r.cfg.Now()
	if pd.state == PodStarting {
		pd.state, pd.readyAt, pd.reason = PodFree, now, ""
		r.problem = ""
		r.startRetry = Retry{}
		r.log.Info("pod ready", "pod", pd.id, "after", now.Sub(pd.createdAt).Round(time.Millisecond).String())
	}

}

// askAgain is how long after a call to pause or resume a sandbox the
// listings call again while the service shows nothing on its way.
const askAgain = 10 * time.Second

// spareGrace is how long a free pod beyond what is wanted is kept, so a
// claim in flight finds it.
const spareGrace = time.Minute

// Want says how many ready pods the work in sight could take now; the
// listings keep at least that many, or the warm count, within the budget.
func (r *RemoteService) Want(n int) {
	defer r.lock()()
	r.wanted = max(n, 0)
}

// A restored placement can be waiting behind a replayed create, even
// at warm == max. Give it priority over both the warm target and new
// claims between registration and the next poll. Ignore slots already
// being released here, but charge them in resumeFitsLocked until confirmed.
func (r *RemoteService) sparesToYieldLocked() int {
	live, waiting := 0, 0
	for _, pd := range r.pods {
		switch pd.state {
		case PodLost, PodPaused, PodPausing:
			continue
		case PodResuming:
			if pd.askedAt.IsZero() {
				waiting++
			}
		}
		live++
	}
	return min(waiting, max(0, live-r.cfg.MaxPods))
}

// Create acquires a ready pod no one holds; ErrNoCapacity with none.
func (r *RemoteService) Create(ctx context.Context) (PodID, error) {
	defer r.lock()()
	var pick *remotePod
	free := 0
	for _, pd := range r.pods {
		if pd.state != PodFree {
			continue
		}
		free++
		if pick == nil || pd.readyAt.Before(pick.readyAt) || pd.readyAt.Equal(pick.readyAt) && pd.seq < pick.seq {
			pick = pd
		}
	}
	if free <= r.sparesToYieldLocked() {
		if !r.cfg.partitioned {
			r.wantUntil = r.cfg.Now().Add(r.cfg.StartTimeout)
		}
		if r.problem != "" {
			return "", fmt.Errorf("%w: %s", ErrNoCapacity, r.problem)
		}
		return "", ErrNoCapacity
	}
	pick.state = PodHeld
	return pick.id, nil
}

// Delete deletes a pod's sandbox, paused or not. A lost or unknown pod is
// left alone.
func (r *RemoteService) Delete(ctx context.Context, id PodID, label AuditLabel) error {
	unlock := r.lock()
	pd := r.pods[id]
	if pd == nil || pd.state == PodLost {
		unlock()
		return nil
	}
	if pd.state != PodPaused {
		r.retireLocked(id)
	}
	delete(r.pods, id)
	delete(r.tickets, pd.ticket)
	unlock()
	r.log.Info("pod deleted", "pod", id, "reason", label.Reason)
	if r.cfg.Audit != nil {
		r.cfg.Audit.Record(AuditRecord{Time: r.cfg.Now().UTC(), Action: AuditDelete, Decision: AuditAllow,
			Reason: "pod deleted: " + label.Reason, TaskID: label.TaskID, WorkspaceID: label.WorkspaceID,
			Initiator: label.Initiator, PodID: string(id), PodName: string(id)})
	}
	r.deleteRemote(ctx, id)
	// Legacy callers may resume another sandbox immediately after Delete.
	// Preserve that fast path only when the service confirms completion.
	if !r.cfg.partitioned {
		code, _ := r.call(ctx, http.MethodGet, "/sandboxes/"+url.PathEscape(string(id)), nil, nil, nil)
		if code == http.StatusNotFound {
			defer r.lock()()
			delete(r.deleting, id)
		}
	}
	return nil
}

// Pause has a held, running pod's sandbox paused. Its next incarnation is
// the first that may serve again: until the service lists it, a resume
// waits, so the incarnation being paused is never handed a task.
func (r *RemoteService) Pause(ctx context.Context, id PodID) error {
	unlock := r.lock()
	pd := r.pods[id]
	if pd == nil || pd.state != PodHeld {
		unlock()
		return fmt.Errorf("pod %s is not held and running", id)
	}
	pd.transition = Retry{}
	pd.state, pd.askedAt, pd.calledAt, pd.serveGen = PodPausing, r.cfg.Now(), r.cfg.Now(), pd.gen+1
	revision := pd.revision
	unlock()
	if err := r.pauseRemote(ctx, id, revision); err != nil {
		return err
	}
	r.log.Info("pod pausing", "pod", id)
	return nil
}

// TryResumeAfterPause reserves a real pause before a warm pod gives way.
// This performs no I/O. As in Resume, the listing must confirm the pause
// and check capacity and revision before any resume request can be sent.
func (r *RemoteService) TryResumeAfterPause(id PodID) bool {
	defer r.lock()()
	pd := r.pods[id]
	if _, stale := r.retries["list"]; stale || !r.cfg.Fenced || r.term == "" || pd == nil || pd.state != PodPaused || r.roomLocked() {
		return false
	}
	after := r.pausingFreeLocked()
	if q := r.pods[after]; q == nil || q.state != PodPausing {
		return false
	}
	pd.after = after
	pd.transition = Retry{}
	pd.state, pd.askedAt, pd.calledAt = PodResuming, time.Time{}, time.Time{}
	return true
}

// Resume has a paused (or pausing) pod's sandbox resumed; the pod is held
// and running again once the service lists the next incarnation running.
// The service's answer comes through the listing, so Resume fails only for
// a pod it does not hold paused, or with ErrNoRoom when the budget has no
// room for its pod (a pausing pod keeps the room it takes). With no room
// but another pod pausing that no other resume waits for, the resume waits
// for that pause and takes its room.
func (r *RemoteService) Resume(ctx context.Context, id PodID) error {
	unlock := r.lock()
	pd := r.pods[id]
	expected := pd != nil && pd.expectedResumes > 0
	if expected {
		pd.expectedResumes--
	}
	switch {
	case pd == nil || pd.state == PodLost:
		unlock()
		return fmt.Errorf("pod %s is not held", id)
	case pd.state != PodPaused && pd.state != PodPausing:
		unlock()
		return nil
	}
	pausing := pd.state == PodPausing
	var after PodID
	if _, stale := r.retries["list"]; stale {
		if expected {
			pd.retryTopUp, pd.retryUntil = true, time.Time{}
		}
		unlock()
		return ErrNoRoom
	}
	pd.retryTopUp = false
	if pausing && !r.roomLocked() {
		for _, other := range r.pods {
			if other.after != id {
				continue
			}
			// X already occupies a slot. Y's earlier reservation on X
			// must survive X returning. Charge Y once and let X wait
			// for a separate release if it has not arrived yet.
			if !r.roomExceptLocked(id) {
				after = r.pausingFreeLocked()
				if after == "" {
					unlock()
					return ErrNoRoom
				}
				pd.stillPausing = true
			}
			r.seq++
			pd.seq = r.seq
			break
		}
	}
	if !pausing && !r.roomLocked() {
		if after = r.pausingFreeLocked(); after == "" {
			unlock()
			return ErrNoRoom
		}
		pausing = true // waits, as a pod resumed while it pauses does
	}
	pd.after = after
	// Resumed while still pausing, it keeps the room its pod still takes,
	// and is resumed by the first listing that shows it paused: no resume
	// was called yet, so its start timeout has not begun.
	pd.transition = Retry{}
	pd.state, pd.askedAt, pd.calledAt = PodResuming, time.Time{}, time.Time{}
	if !pausing {
		pd.askedAt, pd.calledAt = r.cfg.Now(), r.cfg.Now()
	}
	revision := pd.revision
	unlock()
	if after != "" {
		r.log.Info("pod resuming once a pause frees its room", "pod", id, "after", after)
		return nil
	}
	r.log.Info("pod resuming", "pod", id)
	if !pausing {
		r.resumeRemote(ctx, id, revision)
	}
	return nil
}

// A create without a definitive response may already occupy the slot.
// Count it once, whether in backoff or in the batch being posted.
func (r *RemoteService) reservedLocked() int {
	n := r.creating + len(r.deleting)
	if r.pendingNonce != "" && r.creating == 0 {
		n++
	}
	return n
}

// On recovery several paused sandboxes may be waiting for slots.
// Admit their resumes in sequence, counting issued calls immediately.
func (r *RemoteService) resumeFitsLocked(pd *remotePod, remote map[string]remoteSandbox) bool {
	n := r.reservedLocked()
	for _, o := range r.pods {
		if o == pd || o.state == PodPaused || o.state == PodLost {
			continue
		}
		// A later placement may still have a live pod finishing its pause.
		if o.state == PodResuming && o.askedAt.IsZero() && remote[string(o.id)].Status.State == remotePaused {
			// A waiting owner and its still-live donor occupy only one
			// slot. Keep released reservations ahead of an owner trying
			// to use an unrelated slot while its donor is still running.
			if r.donorLiveLocked(o) || !r.donorLiveLocked(pd) && o.seq > pd.seq {
				continue
			}
		}
		n++
	}
	return n < r.cfg.MaxPods
}

// roomLocked reports whether one more pod may run: the pods that run (all
// but the lost and the paused) and the creates under way leave room in the
// budget. Every pod start, create or resume, asks it under r.mu, so the
// budget holds however the starts interleave. Callers hold r.mu.
func (r *RemoteService) roomLocked() bool { return r.roomExceptLocked("") }

func (r *RemoteService) roomExceptLocked(id PodID) bool {
	n := r.reservedLocked()
	for _, pd := range r.pods {
		if pd.id == id || pd.state == PodLost || pd.state == PodPaused {
			continue
		}
		// Other owners still waiting on live donors are represented
		// by those donors. Keep physical admission conservative.
		if id != "" && pd.state == PodResuming && pd.after != id && !pd.stillPausing && r.donorLiveLocked(pd) {
			continue
		}
		n++
	}
	return n < r.cfg.MaxPods
}

// pausingFreeLocked is the first pausing pod no resume waits for, empty when there
// is none. Callers hold r.mu.
func (r *RemoteService) pausingFreeLocked() PodID {
	taken := map[PodID]bool{}
	for _, pd := range r.pods {
		if pd.after != "" {
			taken[pd.after] = true
		}
	}
	var first *remotePod
	for _, pd := range r.pods {
		if pd.state == PodPausing && !taken[pd.id] && (first == nil || pd.seq < first.seq) {
			first = pd
		}
	}
	if first == nil {
		for id := range r.deleting {
			if !taken[id] {
				return id
			}
		}
		return ""
	}
	return first.id
}

// donorLiveLocked reports whether the pending pause or deletion is
// still charged to capacity. A resume may take an earlier confirmed free
// slot, but never a slot promised to a different owner.
func (r *RemoteService) donorLiveLocked(pd *remotePod) bool {
	if pd.after == "" {
		return false
	}
	q := r.pods[pd.after]
	// Once the donor has paused, a later resume of its own needs
	// a separate slot. Its new reservation cannot delay this one.
	return r.deleting[pd.after] || q != nil && q.state == PodPausing
}

// MarkTask writes the task the sandbox runs into its metadata.
func (r *RemoteService) MarkTask(ctx context.Context, id PodID, task string) error {
	_, err := r.call(ctx, http.MethodPatch, "/sandboxes/"+url.PathEscape(string(id))+"/metadata", map[string]string{RemoteTaskKey: task}, nil, nil)
	return err
}

// Adopt takes over the sandboxes a previous run held, each in the state it
// wanted (the listings bring it there), and deletes the rest of this
// manager's.
func (r *RemoteService) Adopt(ctx context.Context, held []Held) error {
	if err := r.barrier(ctx); err != nil {
		return err
	}
	if err := r.restoreCreates(ctx, map[string]*RemoteService{r.cfg.Runtime: r}); err != nil {
		return err
	}
	remote, err := r.listHeld(ctx, held)
	if err != nil {
		return err
	}
	for id, sb := range remote {
		if rt := sb.Extensions["runtime"]; rt != "" && rt != r.cfg.Runtime {
			return fmt.Errorf("sandbox %s belongs to runtime %q; drain before switching", id, rt)
		}
	}
	r.adopt(ctx, held, remote)
	return nil
}

func (r *RemoteService) adopt(ctx context.Context, held []Held, remote map[string]remoteSandbox) {
	want := map[PodID]Held{}
	for _, h := range held {
		want[h.ID] = h
	}
	ids := make([]string, 0, len(remote))
	for id := range remote {
		ids = append(ids, id)
	}
	// Choose one key per owner, independent of its comparison partner.
	// Older records have only an approximate order (claim or pause).
	priority := func(id string) time.Time {
		h := want[PodID(id)]
		state := remote[id].Status.State
		if h.Paused || (state != remotePaused && state != remotePausing) {
			return time.Time{}
		}
		if !h.ResumeAt.IsZero() {
			return h.ResumeAt
		}
		if !h.ClaimedAt.IsZero() {
			return h.ClaimedAt
		}
		return remote[id].Status.LastTransitionAt
	}
	sort.Slice(ids, func(i, j int) bool {
		a, b := priority(ids[i]), priority(ids[j])
		if a.Equal(b) {
			return ids[i] < ids[j]
		}
		return a.Before(b)
	})
	var drop []PodID
	unlock := r.lock()
	now := r.cfg.Now()
	for _, id := range ids {
		sb := remote[id]
		h, keep := want[PodID(id)]
		nonce := sb.Metadata[remoteNonceKey]
		// The reservation already accounts for this unleased create.
		// Reconcile it in tick, before replacing it or admitting a resume.
		if !keep && nonce != "" && nonce == r.pendingNonce {
			continue
		}
		if !keep || nonce == "" || sb.Status.State == remoteFailed || sb.Status.State == remoteStopping {
			if sb.Status.State != remotePaused {
				r.retireLocked(PodID(id))
			}
			drop = append(drop, PodID(id))
			continue
		}
		r.seq++
		ticket := r.ticketFor(nonce)
		pd := &remotePod{id: PodID(id), ticket: ticket, seq: r.seq, state: PodHeld, createdAt: sb.CreatedAt, readyAt: now,
			revision: sb.Extensions["revision"], lifetime: sb.lifetime(), gen: sb.generation(), askedAt: now}
		pd.serveGen = pd.gen
		running := sb.Status.State == remoteRunning
		if running {
			pd.ranSince = sb.Status.LastTransitionAt
		}
		switch {
		case h.Paused && sb.Status.State == remotePaused:
			pd.state = PodPaused
		case h.Paused:
			pd.state, pd.serveGen = PodPausing, pd.gen+1
		case !running:
			pd.state, pd.serveGen = PodResuming, pd.gen+1
			if sb.Status.State == remoteResuming {
				// The service persists the assigned generation before
				// publishing Running. It may already be the resumed pod.
				pd.serveGen = pd.gen
			} else {
				pd.askedAt = time.Time{} // no resume called yet
			}
		}
		r.pods[PodID(id)] = pd
		r.tickets[ticket] = PodID(id)
	}
	// The record persists the desired state, not the pairing with
	// an in-flight pause. Rebuild those reservations before the first
	// inventory, so an unsent resume does not appear to run alongside
	// the pod it waits for. Admit earlier placements first as in tick.
	over := r.reservedLocked() - r.cfg.MaxPods
	for _, pd := range r.pods {
		if pd.state != PodPaused && pd.state != PodLost {
			over++
		}
	}
	for i := len(ids) - 1; i >= 0 && over > 0; i-- {
		pd := r.pods[PodID(ids[i])]
		// A returning donor may still be pausing when leadership changes.
		// Assign the pending release to the later unsent placement even
		// then. Otherwise the first owner waits for the deletion while
		// the donor can take the first confirmed slot.
		if pd == nil || pd.state != PodResuming || !pd.askedAt.IsZero() {
			continue
		}
		pd.after = r.pausingFreeLocked()
		if pd.after == "" {
			break
		}
		pd.stillPausing = remote[ids[i]].Status.State != remotePaused
		over--
	}
	unlock()
	for _, id := range drop {
		r.deleteRemote(ctx, id)
	}
	r.log.Info("pods adopted", "held", len(ids)-len(drop), "deleted", len(drop))
}

// Pod reports one pod.
func (r *RemoteService) Pod(id PodID) (PodInfo, bool) {
	defer r.lock()()
	pd := r.pods[id]
	if pd == nil {
		return PodInfo{}, false
	}
	return pd.info(), true
}

// Inventory lists the pods in creation order.
func (r *RemoteService) Inventory() Inventory {
	defer r.lock()()
	list := make([]*remotePod, 0, len(r.pods))
	for _, pd := range r.pods {
		list = append(list, pd)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].seq < list[j].seq })
	inv := Inventory{Pods: make([]PodInfo, 0, len(list)), PrunedTotal: r.prunedTotal, Problem: r.problem,
		FailureCounts: make(map[FailureKind]int, len(r.failureCounts))}
	for _, op := range []string{"list", "create"} {
		if state, ok := r.retries[op]; ok {
			inv.Problem = state.Message
			break
		}
	}
	for i := len(r.failures) - 1; i >= 0; i-- {
		inv.Failures = append(inv.Failures, r.failures[i])
	}
	for k, n := range r.failureCounts {
		inv.FailureCounts[k] = n
	}
	for _, pd := range list {
		sp := pd.info()
		// A pausing donor is still live. Only a deletion with no live
		// representation can leave both sides absent from the count.
		if pd.state == PodResuming && !pd.stillPausing && pd.after != "" && r.deleting[pd.after] {
			donor := r.pods[pd.after]
			_, stale := r.retries["list"]
			sp.ReservedDeletion = !stale && (donor == nil || donor.state == PodLost)
		}
		inv.Pods = append(inv.Pods, sp)
	}
	return inv
}

// info reports the pod. A resume waiting for another pod's pause reports
// paused, as its sandbox is: it reserves that pause's room (roomLocked
// counts it) but runs no pod yet.
func (pd *remotePod) info() PodInfo {
	state := pd.state
	if pd.state == PodResuming && pd.after != "" {
		state = PodPaused
		if pd.stillPausing {
			state = PodPausing
		}
	}
	registering := state == PodResuming && !pd.askedAt.IsZero()
	generation := pd.gen
	if registering {
		generation = max(generation, pd.serveGen)
	}
	return PodInfo{ResumeDeferred: pd.retryTopUp, Registering: registering, Generation: generation, ID: pd.id, Label: string(pd.id), State: state, CreatedAt: pd.createdAt, LastSeen: pd.lastSeen, Reason: pd.reason}
}

// PutFiles is not supported.
func (r *RemoteService) PutFiles(context.Context, PodID, string, io.Reader) error {
	return ErrUnsupported
}

// GetFiles is not supported.
func (r *RemoteService) GetFiles(context.Context, PodID, string) (io.ReadCloser, error) {
	return nil, ErrUnsupported
}

// Exec is not supported.
func (r *RemoteService) Exec(context.Context, PodID, Command) (Result, error) {
	return Result{}, ErrUnsupported
}

var _ Service = (*RemoteService)(nil)

// ExpectResume pairs with one queued Resume. Only new background creates
// yield to it. An unresolved create may already exist and must still replay.
func (r *RemoteService) ExpectResume(id PodID) {
	defer r.lock()()
	if pd := r.pods[id]; pd != nil {
		pd.expectedResumes++
	}
}

// CancelResumeRetry releases only the refill guard left by a stale list.
func (r *RemoteService) CancelResumeRetry(id PodID) {
	defer r.lock()()
	if pd := r.pods[id]; pd != nil {
		pd.retryTopUp = false
	}
}
