package core

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"sandbox-manager/internal/policy"
)

// Defaults the core applies to a zero Config field.
const (
	// DefaultDispatchInterval is the dispatch tick when none is set.
	DefaultDispatchInterval = time.Second
	// DefaultLeaseMax bounds a lease when no maximum lease time is set.
	DefaultLeaseMax = 2 * time.Hour
	// DefaultDrainTimeout is how long a removed tenant may keep its leases.
	DefaultDrainTimeout = 10 * time.Minute
)

// Config configures a Core. The policy settings are passed to the policy
// (see policy.Config).
type Config struct {
	// SharedKey selects keys that keep one pod for all their tasks.
	SharedKey func(string) bool
	TaskSlots int
	Log       *slog.Logger
	Clock     *Clock
	// Audit receives the audit records; nil writes none.
	Audit *AuditLog
	// Store keeps the dispatch record (required).
	Store Store

	// Kinds are the runtime kinds claimed for. Empty means the pool kind.
	Routes        map[policy.Kind]policy.Route
	Kinds         []policy.Kind
	RemovedReason string
	HoldTimeout   time.Duration
	// Linger is how long a pod stays running for its key before it is
	// held (policy.Config.Linger).
	Linger time.Duration
	// NoPause says the Pool cannot pause a pod (Pool.Pause fails): no key
	// is held.
	NoPause bool
	MaxIdle time.Duration
	MaxPods int
	Backoff time.Duration

	// DispatchInterval is the dispatch tick, the only place tasks are
	// claimed. Zero means DefaultDispatchInterval.
	DispatchInterval time.Duration
	// ReconcileInterval turns on lease reconciliation; zero turns it off.
	ReconcileInterval time.Duration
	// LeaseMax is the longest a lease may last. Zero means DefaultLeaseMax.
	LeaseMax time.Duration
	// DrainTimeout is how long a removed tenant may keep its leases before
	// they are ended; DrainPoll how often it is checked. Zero means
	// DefaultDrainTimeout and one second.
	DrainTimeout time.Duration
	DrainPoll    time.Duration
}

// Core lends pods to tasks. It owns the dispatch state (the policy,
// the held pods, the dispatch record of every task, the tenants) under mu,
// and calls the TaskSource and the Pool only without it, except for the
// Pool's methods that answer from its own state.
type Core struct {
	queueReads  map[policy.Target]queueRead
	queueCursor int
	cfg         Config
	log         *slog.Logger
	clock       *Clock
	source      TaskSource
	pool        Pool
	store       Store

	// The costs of the dispatch tick and the calls it makes (Timings).
	timeTick, timePending, timeClaim, timeWrite timer

	mu sync.Mutex
	// policy is the policy; every placement, claim-selection and
	// lifetime decision comes from it.
	policy *policy.Policy
	// held are the pods acquired from the pool and not handed back, by pod
	// ID; heldSeq numbers their acquisitions.
	held    map[string]*pod
	heldSeq uint64
	// handBacks are the pods the policy handed back, and calls are the
	// pauses and resumes it decided, not yet passed to the pool. calling is
	// set while one settle passes calls to the pool: only it does, so the
	// pool gets them in the order they were decided.
	handBacks []handBack
	calls     []poolCall
	calling   bool
	// leases holds the active leases by task ID; history keeps them, closed
	// ones included, for the lease query.
	leases  map[string]*lease
	history []*lease
	// claimed holds, by task ID, the tasks claimed that no pod has been
	// handed yet.
	claimed map[string]*TaskRow
	// failing holds, by task ID, the failure reports the source has not
	// taken; none goes out before tenantsKnown, set by the first SetTenants.
	failing      map[string]*report
	tenantsKnown bool
	// tenants are the tenants served or draining, by ID.
	tenants map[string]*tenant

	// The dispatch record (see store.go). recorded is the row last saved of
	// each held pod. seq numbers the changes to the record; dirtyPods and
	// dirtyTasks are the rows left to write, each with its change. written
	// is the last change the store holds with every one before it, and
	// lastFailed the last change of a write that failed. writing is set
	// while the writer runs; wrote is closed when a write ends.
	// storeProblem is why the last write failed, empty once one succeeded.
	recorded            map[string]PodRow
	seq                 uint64
	dirtyPods           map[string]unwritten[PodRow]
	dirtyTasks          map[string]unwritten[TaskRow]
	written, lastFailed uint64
	writing             bool
	wrote               chan struct{}
	storeProblem        string
	// deposed is closed once a write found the record taken over.
	deposed chan struct{}
	// freed wakes Run for a claim round when a task ended: its pod may take
	// the next task now rather than at the next tick.
	freed      chan struct{}
	registered chan struct{}
	// Notifications coalesce, but each distinct pod can supply a slot.
	registrations map[string]bool
	completions   int
}

// New builds the core. Connect gives it its sides before it serves anything.
func New(cfg Config) (*Core, error) {
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	if cfg.Clock == nil {
		cfg.Clock = NewClock()
	}
	if cfg.Store == nil {
		return nil, fmt.Errorf("the core needs a store for its dispatch record")
	}
	if cfg.DispatchInterval < 0 || cfg.ReconcileInterval < 0 || cfg.LeaseMax < 0 || cfg.DrainTimeout < 0 || cfg.DrainPoll < 0 {
		return nil, fmt.Errorf("intervals and timeouts must not be negative")
	}
	if cfg.DispatchInterval == 0 {
		cfg.DispatchInterval = DefaultDispatchInterval
	}
	cfg.TaskSlots = max(1, cfg.TaskSlots)
	cfg.Kinds = policy.KindsOrPool(cfg.Kinds)
	if cfg.LeaseMax == 0 {
		cfg.LeaseMax = DefaultLeaseMax
	}
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = DefaultDrainTimeout
	}
	if cfg.DrainPoll == 0 {
		cfg.DrainPoll = time.Second
	}
	c := &Core{cfg: cfg, log: cfg.Log, clock: cfg.Clock, store: cfg.Store, held: map[string]*pod{},
		leases: map[string]*lease{}, claimed: map[string]*TaskRow{}, tenants: map[string]*tenant{},
		failing: map[string]*report{}, recorded: map[string]PodRow{},
		dirtyPods: map[string]unwritten[PodRow]{}, dirtyTasks: map[string]unwritten[TaskRow]{}, wrote: make(chan struct{}), deposed: make(chan struct{}), freed: make(chan struct{}, 1),
		registered: make(chan struct{}, 1), registrations: make(map[string]bool)}
	pol, err := policy.New(policy.Config{
		Runtime: func(id string) string { pd, _ := c.pool.Pod(id); return pd.Runtime },
		Ready: func(id, tenant string, k policy.Kind) bool {
			return c.pool.CanClaim(id, tenant, k)
		},
		Now:       c.now,
		SharedKey: cfg.SharedKey,
		TaskSlots: cfg.TaskSlots,
		Routes:    cfg.Routes, CleanEnabled: slices.Contains(cfg.Kinds, policy.KindClean),
		RemovedReason: cfg.RemovedReason,
		HoldTimeout:   cfg.HoldTimeout,
		Linger:        cfg.Linger,
		NoPause:       cfg.NoPause,
		MaxIdle:       cfg.MaxIdle,
		MaxPods:       cfg.MaxPods,
		Backoff:       cfg.Backoff,
	})
	if err != nil {
		return nil, err
	}
	c.policy = pol
	return c, nil
}

// Connect gives the core its task source and its pool.
func (c *Core) Connect(source TaskSource, pool Pool) {
	c.source, c.pool = source, pool
}

func (c *Core) now() time.Time { return c.clock.Now() }

// tickLocked lets time pass for the policy (holds, idle lifetimes,
// tasks waiting for a pod) and ends leases past the maximum lease time. Callers hold
// c.mu, and settle once they release it.
func (c *Core) tickLocked() {
	c.applyLocked(c.policy.Tick())
	c.expireLeasesLocked()
}

// Touch lets time pass for the policy and the leases.
func (c *Core) Touch() {
	c.mu.Lock()
	c.tickLocked()
	c.mu.Unlock()
	c.settle(context.Background())
}

// Run runs the dispatch tick until ctx ends, and a claim round whenever a
// task ended in between, against the pending lists the last tick read; with
// ReconcileInterval set it also runs the lease reconciliation.
func (c *Core) Run(ctx context.Context) {
	if c.cfg.ReconcileInterval > 0 {
		go c.reconcileLoop(ctx)
	}
	t := time.NewTicker(c.cfg.DispatchInterval)
	defer t.Stop()
	// One pod may register for several tenants in quick succession. Give
	// their registrations a single short window before ranking the known
	// backlog. Later notifications never extend the deadline or stop ticks.
	var ready <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.DispatchOnce(ctx)
		case <-c.registered:
			if ready == nil {
				ready = time.After(5 * time.Millisecond)
			}
		case <-ready:
			ready = nil
			c.mu.Lock()
			n := len(c.registrations)
			clear(c.registrations)
			c.mu.Unlock()
			c.claimBatch(ctx, n)
		case <-c.freed:
			c.mu.Lock()
			n := c.completions
			c.completions = 0
			c.mu.Unlock()
			c.claimBatch(ctx, n)
		}
	}
}
