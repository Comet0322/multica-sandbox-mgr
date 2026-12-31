package policy

import (
	"cmp"
	"slices"
	"time"
)

// StatusQueued is the status of a pending task nobody has claimed yet.
const StatusQueued = "queued"

// Pending is a task on a pending list, as the server lists it.
type Pending struct {
	Kind Kind
	// Key is a placement hint only. The claim determines ownership.
	Key       string
	ID        string
	Priority  int
	CreatedAt time.Time
	// Status is the server's task status. The list also holds tasks already
	// handed to a claimer ("dispatched"); only StatusQueued ones are ordered.
	Status string
}

// pendingList is the last pending list read for a target.
type pendingList struct {
	// queued are the list's queued tasks not yet claimed here.
	queued []Pending
	// probed is set once a claim was sent that no queued task accounted for,
	// or a claim returned nothing. No such claim is sent again until the next
	// list: the claim lets the server promote deferred retries and reclaim
	// stale dispatches, which never show as queued, so it is worth one try per
	// list and no more.
	probed bool
}

// PendingChanged records the pending list of a tenant's runtimes of one
// kind, read on a dispatch tick. It replaces the previous one.
func (p *Policy) PendingChanged(tenant string, kind Kind, tasks []Pending) {
	l := &pendingList{}
	for _, t := range tasks {
		if t.Status == StatusQueued {
			if len(p.cfg.Routes) > 0 {
				t.Kind = kind
			}
			l.queued = append(l.queued, t)
		}
	}
	slices.SortFunc(l.queued, comparePending)
	p.pending[Target{tenant, kind}] = l
	delete(p.unread, Target{tenant, kind})
}

// PendingUnknown forgets a pending list that could not be read. The target
// is then claimed for in turn, as if no lists were read at all, and its
// tenant lends nothing until its list is read again.
func (p *Policy) PendingUnknown(tenant string, kind Kind) {
	delete(p.pending, Target{tenant, kind})
	p.unread[Target{tenant, kind}] = true
}

// unclaimed omits the expected tasks of outstanding claims, even if
// the upstream list changed order or stopped reporting those tasks.
func (p *Policy) unclaimed(tg Target) []Pending {
	l := p.pending[tg]
	if l == nil {
		return nil
	}
	rest := l.queued
	for _, r := range p.inFlight {
		if r.target != tg || r.hint == nil {
			continue
		}
		for i, q := range rest {
			if q.ID == r.hint.ID {
				rest = slices.Concat(rest[:i], rest[i+1:])
				break
			}
		}
	}
	return rest
}

// claimOrder lists the targets to try for a claim, best first. The targets
// with a queued task come first, in fair order (see fairOrder); tasks that
// claims in flight will take are left out. Then come, in turn after the
// target claimed for last, the targets still worth one claim without a
// queued task: those whose pending list is unknown, and those not yet probed
// since their last list.
func (p *Policy) claimOrder(req ClaimRequest) []Target {
	var targets []Target
	for _, t := range req.Tenants {
		for _, k := range req.Kinds {
			targets = append(targets, Target{t, k})
		}
	}
	heads := map[Target]Pending{}
	for _, tg := range targets {
		l := p.pending[tg]
		if l == nil {
			continue
		}
		if rest := p.unclaimed(tg); len(rest) > 0 {
			heads[tg] = head(rest)
		}
	}
	order := p.fairOrder(heads)
	n := len(targets)
	start := 0
	if i := slices.Index(targets, p.lastTarget); i >= 0 {
		start = i + 1
	}
	for i := 0; i < n; i++ {
		tg := targets[(start+i)%n]
		if l := p.pending[tg]; (l == nil || !l.probed) && !slices.Contains(order, tg) {
			order = append(order, tg)
		}
	}
	return order
}

func comparePending(a, b Pending) int {
	if c := cmp.Compare(b.Priority, a.Priority); c != 0 {
		return c
	}
	if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
		return c
	}
	return cmp.Compare(a.ID, b.ID)
}

// head is the task the server hands out first from a pending list: the
// highest priority, then the oldest.
func head(tasks []Pending) Pending { return slices.MinFunc(tasks, comparePending) }

// claimable reports whether a claim may be sent for a target now: its
// tenant is served, not excluded from this round, not backing off, and one
// more task fits in its quota.
func (p *Policy) claimable(tg Target, req ClaimRequest) bool {
	s, served := p.tenants[tg.Tenant]
	if !served || slices.Contains(req.Exclude, tg) || p.cfg.Now().Before(p.backoff[p.retryTarget(tg)]) {
		return false
	}
	if s.Quota == 0 || p.running(tg.Tenant) < s.Quota {
		return true
	}
	pd := p.pendingOwner(tg)
	return pd != nil && pd.phase == PhaseRunning && pd.claim == nil
}

func (p *Policy) pendingOwner(tg Target) *podState {
	if l := p.pending[tg]; l != nil && len(l.queued) > 0 {
		return p.sharedPod(tg.Tenant, tg.Kind, head(l.queued).Key)
	}
	return nil
}

// claimSent records a claim sent for a target: when no queued task of its
// pending list accounts for it, it is the one claim allowed per list.
func (p *Policy) claimSent(claim *claimInFlight) {
	tg := claim.target
	l := p.pending[tg]
	if l == nil {
		return
	}
	n := 0
	for _, r := range p.inFlight {
		if r.target == tg {
			n++
		}
	}
	if n > len(l.queued) && !l.probed {
		claim.probed = l
		l.probed = true
	}
}

// claimAnswered updates a target's pending list with a claim's outcome: a
// returned task is no longer queued, and an empty claim means nothing more is
// claimable there until the next list.
func (p *Policy) claimAnswered(tg Target, t *Task, failed bool) {
	l := p.pending[tg]
	if l == nil || failed {
		return
	}
	if t == nil {
		l.queued, l.probed = nil, true
		return
	}
	l.queued = slices.DeleteFunc(l.queued, func(q Pending) bool { return q.ID == t.ID })
}

// ClaimRequest asks for a claim, with what the caller knows of the pods the
// policy does not hold.
type ClaimRequest struct {
	// Registered limits actual claims to targets with a daemon registration.
	// Demand for other targets can still provision capacity.
	Registered func(Target) bool
	// Confirmed is required before retiring a pod for unclaimed demand.
	Confirmed func(Target) bool

	// First evaluation of a new dispatch tick, before any Acquire retries.
	RefreshCapacity bool
	// ReservedDeletions names accepted restore owners absent from LivePods
	// because the deletion providing their slot is still being confirmed.
	ReservedDeletions []string
	// IdleOnly permits one follow-up on a known queue after an idle
	// placement. Never acquire, reclaim, probe, or bypass a higher turn.
	IdleOnly  bool
	Capacity  map[string]Capacity
	Exhausted map[string]bool
	// Tenants are the tenants that may be claimed from, in rotation order
	// for claims no queued task orders.
	Tenants []string
	// Kinds are the runtime kinds claimed for.
	Kinds []Kind
	// Exclude are targets already tried in this round.
	Exclude []Target
	// NoCapacity says the pool has no ready pod to give this round.
	NoCapacity bool
	// LivePods counts every pod that runs: warm, starting, running and
	// idle, not the paused (held) ones nor the lost ones. With
	// Config.MaxPods it tells whether the budget is full; without it the
	// guarantees are scaled to it.
	LivePods int
	// Starting counts the pods on their way to ready. Each will take a
	// queued task, so no idle pod is deleted for the work they cover.
	Starting int
}

// RequestClaim picks the target to claim for and sets aside a pod any task
// of it can run on: an idle pod of the tenant for the pool kind, else a warm
// pod. It returns at most one Claim. While tasks wait for a pod, claims
// against existing running owners can still proceed. For the waiting tasks
// the policy asks for a pod with Acquire, or, when the pool
// has none to give, deletes an idle pod for the oldest (see makeRoom). When
// the first target that may claim has no such pod, the policy asks for one
// with Acquire; when the budget is full, it deletes an idle pod for a target
// with a queued task that the pods starting do not cover (see roomFor).
// Otherwise the task stays queued upstream until a pod is ready or a running
// task ends.
func (p *Policy) RequestClaim(req ClaimRequest) []Decision {
	p.capacity = req.Capacity
	p.livePods = req.LivePods
	if req.RefreshCapacity {
		for _, ts := range p.waiting {
			ts.awaitCapacity = false
		}
	}
	if req.IdleOnly && (len(p.waiting) != 0 || len(req.Kinds) != 1) {
		return nil
	}
	p.trimStarting()
	ds := p.placeWaiting()
	// A replacement that cannot take another tenant's reserved capacity
	// must not prevent that tenant from claiming its own work.
	replacing := map[string]bool{}
	covered := map[Target]int{}
	for _, ts := range p.waiting {
		if ts.awaitCapacity {
			continue
		}
		runtime := p.cfg.Routes[ts.Kind].Runtime
		if replacing[runtime] || p.cfg.MaxPods > 0 && !p.mayTakePod(ts.Tenant) {
			continue
		}
		replacing[runtime] = true
		local := p.local(req, ts.Kind)
		if !local.NoCapacity {
			return append(ds, Acquire{Runtime: runtime})
		}
		if d := p.makeRoom(Target{ts.Tenant, ts.Kind}, local, covered, true); d != nil {
			return append(ds, d)
		}
	}
	for _, tg := range p.claimOrder(req) {
		runtime := p.cfg.Routes[tg.Kind].Runtime
		req := p.local(req, tg.Kind)
		registered := req.Registered == nil || req.Registered(tg)
		if !registered && len(p.unclaimed(tg)) == 0 {
			continue
		}
		if !p.claimable(tg, req) {
			continue
		}
		// A tenant takes its own idle pod only as it may a warm one: either
		// way it occupies one more pod.
		take := p.mayTakePod(tg.Tenant)
		var pd *podState
		// Pending lists may omit keys. Prefer the known owner even at
		// full budget, and always recheck the actual task in placeFor.
		if owner := p.pendingOwner(tg); owner != nil && owner.claim == nil && (owner.phase == PhaseRunning || take && owner.phase == PhaseLinger) {
			pd = owner
		}
		if pd == nil && take && !p.clean(tg.Kind) {
			pd = p.idlePod(tg.Tenant, tg.Kind, nil)
		}
		if req.IdleOnly && (pd == nil || pd.phase != PhaseIdle || p.pendingOwner(tg) != nil ||
			p.probing(tg) || len(p.unclaimed(tg)) == 0) {
			return nil
		}
		if replacing[runtime] {
			// Waiting tasks already had first choice in placeWaiting.
			// Reuse a tenant's idle pod for known queued work without
			// taking a warm replacement or starting a held owner.
			if pd == nil {
				continue
			}
			// A claim can return a different key from the hint. The
			// idle pod must be usable even if that key is shared.
			reuse := pd.phase == PhaseIdle && p.canReuseIdle(tg.Kind, p.cfg.SharedKey != nil) &&
				p.pending[tg] != nil && !p.probing(tg) && p.pendingOwner(tg) == nil
			if pd.phase != PhaseRunning && !reuse {
				continue
			}
		}
		if pd == nil && take {
			pd = p.warmPod(tg.Tenant, tg.Kind, nil)
		}
		matchedWarm := false
		if pd != nil && (pd.phase == PhaseIdle || pd.phase == PhaseWarm) && len(req.Kinds) > 1 && !p.probing(tg) && p.pendingOwner(tg) == nil {
			if match := p.claimMatch(tg, req.Kinds, replacing[runtime]); match != nil {
				matchedWarm = pd.phase == PhaseIdle && match.phase == PhaseWarm
				pd = match
			}
		}
		// With the budget full, a lingering pod takes the claim: a task of
		// its key runs on it; any other waits, and the pod is paused for it.
		if pd == nil && take && p.full(req, tg.Kind) {
			pd = p.lingeringPod(tg)
		}
		list := p.pending[tg]
		if pd == nil && req.NoCapacity && p.cfg.TaskSlots > 1 && (list == nil || len(list.queued) > 0 && head(list.queued).Key == "") {
			// Without a key hint, a spare slot still permits a claim.
			// A different key must wait for its own pod.
			for _, candidate := range p.sortedPods() {
				if p.same(candidate.kind, tg.Kind) && candidate.tenant == tg.Tenant && candidate.phase == PhaseRunning && candidate.claim == nil && p.shared(candidate.key) && len(candidate.tasks) < p.cfg.TaskSlots {
					pd = candidate
					break
				}
			}
		}
		if pd == nil {
			if !take {
				continue
			}
			// A full pool can still have a free pod. Try it before
			// retiring a tenant's idle pod for this work.
			if !req.NoCapacity {
				return append(ds, Acquire{Runtime: runtime})
			}
			if d := p.roomFor(tg, req, covered); d != nil {
				return append(ds, d)
			}
			continue
		}
		if !registered || !p.ready(pd, tg.Tenant, tg.Kind) {
			if req.IdleOnly {
				return nil
			}
			continue
		}
		if pd.phase == PhaseWarm && len(req.Kinds) == 1 && p.pendingOwner(tg) == nil && len(p.unclaimed(tg)) > 0 {
			pd = p.exclusiveWarm(tg, pd, req)
		}
		p.nextClaim++
		r := &claimInFlight{id: p.nextClaim, pod: pd, target: tg, matchedWarm: matchedWarm}
		if rest := p.unclaimed(tg); len(rest) > 0 {
			hint := head(rest)
			r.hint = &hint
		}
		p.inFlight[r.id] = r
		pd.claim = r
		r.previous, p.lastTarget = p.lastTarget, tg
		p.claimSent(r)
		return append(ds, Claim{Tenant: tg.Tenant, Kind: tg.Kind, ID: r.id, Pod: pd.id})
	}
	return ds
}

// exclusiveWarm preserves the chosen tenant and kind. If only the
// first tenant can use the other pod, leave the selected pod for a
// queued tenant who can claim it. Check at most two warm pods per user.
func (p *Policy) exclusiveWarm(first Target, selected *podState, req ClaimRequest) *podState {
	var other *podState
	for _, pd := range p.pods {
		if pd == selected || pd.phase != PhaseWarm || pd.claim != nil || !p.matches(pd.id, first.Kind) {
			continue
		}
		if other != nil {
			return selected
		}
		other = pd
	}
	if other == nil || !other.tenants[first.Tenant] {
		return selected
	}
	shared := false
	for _, id := range req.Tenants {
		tg := Target{id, first.Kind}
		if id == first.Tenant || len(p.unclaimed(tg)) == 0 || p.probing(tg) || !p.claimable(tg, req) || !p.mayTakePod(id) || p.pendingOwner(tg) != nil {
			continue
		}
		if !p.clean(first.Kind) && p.idlePod(id, first.Kind, nil) != nil {
			continue
		}
		if other.tenants[id] && p.ready(other, id, first.Kind) {
			return selected
		}
		if !shared && selected.tenants[id] && p.ready(selected, id, first.Kind) {
			shared = true
		}
	}
	if !shared || !p.ready(other, first.Tenant, first.Kind) {
		return selected
	}
	return other
}

// roomFor deletes an idle pod to make room for a target that may take a
// pod and has none: when the target has a queued task no claim in flight
// accounts for, and makeRoom finds the room is to be made. Nil when nothing
// is to go.
func (p *Policy) roomFor(tg Target, req ClaimRequest, covered map[Target]int) Decision {
	if p.probing(tg) || p.pending[tg] == nil {
		return nil
	}
	return p.makeRoom(tg, req, covered, false)
}

// committedRestores recognizes a full backing hidden by deletion-backed
// restores. Require both the pool's distinct reservations and a complete
// policy placement for every slot. Do not charge uncertain starts or
// count a donor still present in the live inventory twice.
func (p *Policy) committedRestores(req ClaimRequest, k Kind) bool {
	if len(req.ReservedDeletions) == 0 || req.Starting != 0 {
		return false
	}
	limit, live := p.cfg.MaxPods, req.LivePods
	if r, ok := p.cfg.Routes[k]; ok {
		limit, live = r.Max, p.capacity[r.Runtime].Live
	}
	if limit <= live || limit-live > len(req.ReservedDeletions) {
		return false
	}
	held, reserved := 0, 0
	for id, pd := range p.pods {
		if pd.phase.Paused() || pd.phase == PhaseWarm || !p.same(pd.kind, k) {
			continue
		}
		held++
		if pd.phase == PhaseRunning && slices.Contains(req.ReservedDeletions, id) && p.matches(id, k) {
			reserved++
		}
	}
	return held == limit && live+reserved == limit
}

// makeRoom pauses a lingering pod, or else deletes an idle pod, for a
// tenant's work: when the budget is
// full or committed, starts do not cover the work in sight, and any unassigned
// starts leave guaranteed or weighted demand uncovered. The idle pod
// goes of a tenant with nothing queued first, then of the tenant that stands
// highest (fair order's last), then the one idle longest. The lingering
// pod paused is the one whose linger ends first. The pod that
// starts in its room counts for the tenant. Nil when nothing is to go.
func (p *Policy) makeRoom(tg Target, req ClaimRequest, covered map[Target]int, waiting bool) Decision {
	// A retirement is an intention, not a physical reservation. Recheck
	// demand before charging a vacancy or an in-progress start. A real
	// start whose original queue is covered becomes anonymous supply.
	promised := !p.full(req, tg.Kind)
	committed := promised && !waiting && p.committedRestores(req, tg.Kind)
	if committed {
		promised = false
	}
	if promised && waiting {
		return nil
	}
	starting, assigned := 0, 0
	remaining := map[string]int{}
	for _, t := range p.startingFor {
		if !p.same(t.Kind, tg.Kind) {
			continue
		}
		if !waiting && (promised || req.Starting > 0) {
			if !slices.Contains(req.Tenants, t.Tenant) {
				continue
			}
			if _, seen := remaining[t.Tenant]; !seen {
				_, remaining[t.Tenant] = p.wanted([]string{t.Tenant}, req.Kinds, t)
			}
			if remaining[t.Tenant] <= 0 {
				continue
			}
			remaining[t.Tenant]--
		}
		starting++
		if t.Tenant == tg.Tenant {
			assigned++
		}
	}
	if promised {
		room := p.cfg.MaxPods - p.livePods
		if route, ok := p.cfg.Routes[tg.Kind]; ok {
			room = route.Max - p.capacity[route.Runtime].Live
		}
		if room <= 0 || room+req.Starting != starting {
			return nil
		}
	}
	// Kinds on one runtime can share an issue owner. Count their demand
	// together, without letting another tenant's backlog justify a second
	// retirement for work already covered.
	total, need := p.wanted(req.Tenants, req.Kinds, tg)
	// Give anonymous starts on this backing first refusal. Beyond a
	// guarantee, only replace unused idle capacity up to the weighted
	// target. Starts for other tenants do not cover this tenant's work.
	shared := committed
	free := max(0, req.Starting-starting)
	if free > 0 || promised {
		// wanted combines sibling kinds. A start used by an earlier
		// queue in this round cannot cover a second queue as well.
		for t, n := range covered {
			if p.same(t.Kind, tg.Kind) {
				if t.Tenant == tg.Tenant {
					return nil
				}
				free -= n
			}
		}
		gap := p.guarantees()[tg.Tenant] - p.occupiedPods(tg.Tenant) - assigned
		if free >= gap {
			shared = true
			gap = max(gap, p.targetGap(tg.Tenant))
		}
		missing := min(gap, need-assigned)
		if missing <= free {
			covered[tg] = max(0, missing)
			return nil
		}
	}
	// A warm pod for another tenant reduces the pool-wide count but
	// cannot cover this tenant's work.
	if req.Starting >= max(total, need) || min(assigned, req.Starting) >= need {
		return nil
	}
	var linger *podState
	for _, pd := range p.sortedPods() {
		if p.same(pd.kind, tg.Kind) && pd.phase == PhaseLinger && pd.claim == nil && (linger == nil || pd.until.Before(linger.until)) {
			linger = pd
		}
	}
	if linger != nil && !shared {
		if !waiting && req.Confirmed != nil && !req.Confirmed(tg) {
			return ConfirmDemand{Target: tg}
		}
		p.startingFor = append(p.startingFor, tg)
		return p.hold(linger, p.cfg.Now(), "")
	}
	g := p.guarantees()
	keep := p.keeps(g)
	goesFirst := func(a, b *podState) bool {
		aq, bq := len(p.Queued(a.tenant)) > 0, len(p.Queued(b.tenant)) > 0
		if aq != bq {
			return !aq
		}
		if a.tenant != b.tenant {
			if c := compareShares(p.shareOf(a.tenant, g), p.shareOf(b.tenant, g)); c != 0 {
				return c > 0
			}
		}
		return a.since.Before(b.since)
	}
	var best *podState
	returning := !shared && g[tg.Tenant] > p.occupiedPods(tg.Tenant)+assigned
	// Starting pods are supply for the whole backing. An idle pod
	// should not renew a lease above its tenant's fair target when
	// those starts still leave another tenant short.
	excess := map[string]bool{}
	if shared {
		// Prefer reuse on a tie after allocating the remaining starts.
		recipient := p.shareOf(tg.Tenant, g)
		recipient.excess += free
		recipient.belowGuarantee = false
		for _, s := range p.Shares() {
			excess[s.Tenant] = s.Queued > 0 && s.Occupied >= s.Target && s.Occupied >= s.GuaranteeInEffect &&
				compareShares(p.shareOf(s.Tenant, g), recipient) > 0
		}
	}
	// For ordinary queued work, let a tenant below its share keep the
	// idle pods it can reuse now. A returning guarantee or an already
	// claimed task still takes precedence.
	reuse := map[string]int{}
	if !returning && !shared && !waiting {
		for _, s := range p.Shares() {
			if s.Tenant == tg.Tenant || s.Queued == 0 || s.Idle == 0 || s.Occupied >= s.Target {
				continue
			}
			if !slices.Contains(req.Tenants, s.Tenant) || !p.mayTakePod(s.Tenant) {
				continue
			}
			if limit := p.tenants[s.Tenant].Quota; limit > 0 {
				s.Target = min(s.Target, s.Occupied+limit-p.running(s.Tenant))
			}
			reuse[s.Tenant] = s.Target
		}
	}
	reserved := map[string]map[*podState]bool{}
	for _, pd := range p.sortedPods() {
		if !p.same(pd.kind, tg.Kind) || pd.phase != PhaseIdle || pd.claim != nil {
			continue
		}
		if shared && (pd.tenant == tg.Tenant || p.wants(pd.tenant) && !excess[pd.tenant]) {
			continue
		}
		if pd.tenant != tg.Tenant && (keep[pd.tenant] > 0 || reuse[pd.tenant] > 0) {
			if _, ok := reserved[pd.tenant]; !ok {
				reserved[pd.tenant] = p.reserveIdle(pd.tenant, keep[pd.tenant], reuse[pd.tenant], req.Kinds, tg.Kind, returning)
			}
			if reserved[pd.tenant][pd] {
				continue
			}
		}
		if best == nil || goesFirst(pd, best) {
			best = pd
		}
	}
	if best == nil {
		return nil
	}
	if !waiting && req.Confirmed != nil && !req.Confirmed(tg) {
		return ConfirmDemand{Target: tg}
	}
	d := p.delete(best, Delete{Pod: best.id, Reason: reasonRoom})
	p.startingFor = append(p.startingFor, tg)
	return d
}

// A tenant keeps one aggregate reserve. Match its queued work first,
// counting each ready idle pod once. To return a loan, an idle pod on
// another backing can also preserve the donor's unused entitlement.
func (p *Policy) reserveIdle(tenant string, keep, reuse int, kinds []Kind, requested Kind, returning bool) map[*podState]bool {
	occupied := p.occupiedPods(tenant)
	n := max(keep, reuse) - occupied
	if n <= 0 {
		return nil
	}
	if returning && len(p.cfg.Routes) > 0 {
		kinds = nil
		for k := range p.cfg.Routes {
			kinds = append(kinds, k)
		}
		slices.Sort(kinds)
	}
	var idle []*podState
	for _, pd := range p.sortedPods() {
		if pd.phase == PhaseIdle && pd.claim == nil && pd.tenant == tenant && pd.tenants[tenant] {
			idle = append(idle, pd)
		}
	}
	demand := p.queuedPodDemand(tenant, kinds, true)
	saved := map[*podState]bool{}
	for pd := range p.matchPods(tenant, demand, idle, n) {
		saved[pd] = true
	}
	// Only a guarantee can keep an idle slot without matching demand.
	n = keep - occupied
	if len(saved) >= n {
		return saved
	}
	// Keep other backings first, then pods serving the requested kind.
	// The replacement must come from the requested backing.
	slices.Reverse(idle)
	var order []Kind
	for _, k := range kinds {
		if !p.same(k, requested) {
			order = append(order, k)
		}
	}
	order = append(order, requested)
	for _, k := range kinds {
		if k != requested && p.same(k, requested) {
			order = append(order, k)
		}
	}
	for _, k := range order {
		if p.clean(k) {
			continue
		}
		for _, pd := range idle {
			if len(saved) == n {
				return saved
			}
			if !saved[pd] && p.ready(pd, tenant, k) {
				saved[pd] = true
			}
		}
	}
	return saved
}

// targetGap charges each assigned replacement once against the
// tenant-wide share, even if it is on a different backing.
func (p *Policy) targetGap(tenant string) int {
	assigned := 0
	for _, t := range p.startingFor {
		if t.Tenant == tenant {
			assigned++
		}
	}
	for _, s := range p.shares(true) {
		if s.Tenant == tenant {
			return s.Target - s.Occupied - assigned
		}
	}
	return 0
}

// full reports whether the budget has no room for another pod: by the
// policy's count, or the pool's when it keeps the budget.
func (p *Policy) full(req ClaimRequest, k Kind) bool {
	if p.cfg.MaxPods == 0 {
		return req.NoCapacity
	}
	return !p.hasRoom(k)
}

// lingeringPod is a lingering pod of the target no claim was made against,
// the one whose linger ends first.
func (p *Policy) lingeringPod(tg Target) *podState {
	var best *podState
	for _, pd := range p.sortedPods() {
		if pd.phase == PhaseLinger && pd.tenant == tg.Tenant && pd.kind == tg.Kind && pd.claim == nil && (best == nil || pd.until.Before(best.until)) {
			best = pd
		}
	}
	return best
}

// trimStarting forgets the oldest starts made for a tenant beyond the room
// the policy's own running pods leave in the budget: that room went to a
// paused pod's resume, or its pod never came.
func (p *Policy) trimStarting() {
	room := p.budget()
	for _, pd := range p.pods {
		if !pd.phase.Paused() {
			room--
		}
	}
	if n := len(p.startingFor) - max(room, 0); n > 0 {
		p.startingFor = p.startingFor[n:]
	}
}

// probing reports whether a claim for the target would be a probe: its
// pending list was read and has no queued task left that claims in flight
// do not account for.
func (p *Policy) probing(tg Target) bool {
	l := p.pending[tg]
	if l == nil {
		return false
	}
	inFlight := 0
	for _, r := range p.inFlight {
		if r.target == tg {
			inFlight++
		}
	}
	return len(l.queued) <= inFlight
}

// ExpectedIdle reports a known pending task returned on its own idle pod.
func (p *Policy) ExpectedIdle(id ClaimID, task string) bool {
	r := p.inFlight[id]
	return r != nil && r.hint != nil && r.hint.ID == task && r.pod.phase == PhaseIdle
}

// CancelClaim releases an unsent selection without treating the upstream
// as empty or failed. A newer list or later selection keeps its own state.
func (p *Policy) CancelClaim(id ClaimID) {
	r := p.inFlight[id]
	if r == nil {
		return
	}
	delete(p.inFlight, id)
	r.pod.claim = nil
	if r.probed != nil && p.pending[r.target] == r.probed {
		r.probed.probed = false
	}
	if p.nextClaim == id {
		p.lastTarget = r.previous
	}
}

// ClaimReturned records a claim's outcome: the task it returned, nil when it
// returned none, with failed set when the upstream call failed. The task
// goes where placeFor says; the pod the claim was made against is free again and keeps
// its phase when the task goes elsewhere.
func (p *Policy) ClaimReturned(id ClaimID, t *Task, failed bool) []Decision {
	return p.finishClaim(id, t, failed, nil)
}

// PlaceClaim checks the real task's owner before letting it reserve one
// pending pause. reserve must be atomic, local and never start a pod.
func (p *Policy) PlaceClaim(id ClaimID, t Task, reserve func(owner string) bool) []Decision {
	return p.finishClaim(id, &t, false, reserve)
}

func (p *Policy) finishClaim(id ClaimID, t *Task, failed bool, reserve func(string) bool) []Decision {
	r := p.inFlight[id]
	if r == nil {
		// The pod the claim was made against went away while it was in flight.
		if t == nil {
			return nil
		}
		ts := &taskState{Task: *t}
		if pd, giveWay := p.placeFor(ts, nil); pd != nil {
			return p.put(pd, giveWay, ts)
		}
		p.wait(ts)
		return nil
	}
	delete(p.inFlight, id)
	r.pod.claim = nil
	if failed {
		p.backoff[p.retryTarget(r.target)] = p.cfg.Now().Add(p.cfg.Backoff)
	} else {
		delete(p.backoff, p.retryTarget(r.target))
	}
	p.claimAnswered(r.target, t, failed)
	closed := ClaimClosed{Claim: id, Pod: r.pod.id}
	if t == nil {
		return []Decision{closed}
	}
	ts := &taskState{Task: *t}
	pd, giveWay := p.placeFor(ts, r)
	if pd == nil {
		p.wait(ts)
		return []Decision{closed}
	}
	if reserve != nil && giveWay == r.pod && giveWay.phase == PhaseWarm && pd.phase == PhaseHeld && reserve(pd.id) {
		// The reservation transfers a slot already counted by the pool.
		// The held owner still consumes quota and the warm pod stays free.
		p.livePods--
		giveWay = nil
	}
	ds := p.put(pd, giveWay, ts)
	if pd == r.pod || giveWay == r.pod {
		return ds
	}
	return append(ds, closed)
}

// Wanted is how many more ready pods the work in sight could take now: the
// tasks waiting for a pod, and each served tenant's queued tasks that no
// claim in flight accounts for, within its quota's room, less its idle pods
// for its pool tasks and the warm pods no claim was made against. A queued
// task of a key with a held pod resumes that pod instead, which the pending
// list does not tell, so this may ask for more than is used.
func (p *Policy) Wanted(tenants []string, kinds []Kind) int {
	total, _ := p.wanted(tenants, kinds, Target{})
	return total
}

type podDemand struct {
	kinds  []Kind
	shared bool
}

// queuedPodDemand counts a shared key once on each backing, across
// sibling kinds. A held owner can need a slot to resume but does not
// need a different idle pod reserved for its files.
func (p *Policy) queuedPodDemand(tenant string, kinds []Kind, idleOnly bool) []podDemand {
	type issue struct{ runtime, key string }
	seen := map[issue]bool{}
	for _, pd := range p.pods {
		if pd.tenant == tenant && p.shared(pd.key) && (idleOnly || !pd.phase.Paused()) {
			seen[issue{p.cfg.Routes[pd.kind].Runtime, pd.key}] = true
		}
	}
	for _, ts := range p.waiting {
		if ts.Tenant == tenant && p.shared(ts.Key) {
			seen[issue{p.cfg.Routes[ts.Kind].Runtime, ts.Key}] = true
		}
	}
	for _, r := range p.inFlight {
		if r.target.Tenant == tenant && r.hint != nil && p.shared(r.hint.Key) {
			seen[issue{p.cfg.Routes[r.target.Kind].Runtime, r.hint.Key}] = true
		}
	}
	groups := map[issue]int{}
	var demand []podDemand
	for _, k := range kinds {
		tg := Target{tenant, k}
		if p.cfg.Now().Before(p.backoff[p.retryTarget(tg)]) {
			continue
		}
		for _, q := range p.unclaimed(tg) {
			shared := p.shared(q.Key)
			if idleOnly && !p.canReuseIdle(k, shared) {
				continue
			}
			if shared {
				id := issue{p.cfg.Routes[k].Runtime, q.Key}
				if seen[id] {
					continue
				}
				if i, ok := groups[id]; ok {
					if !slices.Contains(demand[i].kinds, k) {
						demand[i].kinds = append(demand[i].kinds, k)
					}
					continue
				}
				groups[id] = len(demand)
			}
			demand = append(demand, podDemand{[]Kind{k}, shared})
		}
	}
	return demand
}

// claimMatch pins the chosen head to the kind being claimed. Other
// issues can use any of their kinds. Never spend a waiting task's warm
// replacement on an idle reuse exception.
func (p *Policy) claimMatch(target Target, kinds []Kind, idleOnly bool) *podState {
	if len(p.unclaimed(target)) == 0 {
		return nil
	}
	if i := slices.Index(kinds, target.Kind); i > 0 {
		kinds = slices.Clone(kinds)
		copy(kinds[1:i+1], kinds[:i])
		kinds[0] = target.Kind
	}

	demand := p.queuedPodDemand(target.Tenant, kinds, idleOnly)
	if len(demand) < 2 || demand[0].kinds[0] != target.Kind {
		return nil
	}
	demand[0].kinds = demand[0].kinds[:1]
	var pods []*podState
	for _, pd := range p.pods {
		if pd.claim != nil || !pd.tenants[target.Tenant] || !p.matches(pd.id, target.Kind) {
			continue
		}
		if pd.phase == PhaseIdle && pd.tenant == target.Tenant || pd.phase == PhaseWarm && !idleOnly {
			pods = append(pods, pd)
		}
	}
	limit := len(demand)
	if quota := p.tenants[target.Tenant].Quota; quota > 0 {
		limit = min(limit, quota-p.running(target.Tenant))
	}
	for pd, m := range p.matchPods(target.Tenant, demand, pods, limit) {
		if m.index == 0 {
			return pd
		}
	}
	return nil
}

// wanted also reports one tenant's demand after matching its compatible
// idle and warm pods. The caller supplies the kinds sharing one runtime.
func (p *Policy) wanted(tenants []string, kinds []Kind, target Target) (total, need int) {
	tenant := target.Tenant
	if len(kinds) == 0 {
		return 0, 0
	}
	var demand []podDemand
	var supply []*podState
	for _, ts := range p.waiting {
		if p.same(ts.Kind, kinds[0]) {
			total++
			if ts.Tenant == tenant {
				demand = append(demand, podDemand{[]Kind{ts.Kind}, p.shared(ts.Key)})
				need++
			}
		}
	}
	for _, t := range tenants {
		s, served := p.tenants[t]
		if !served {
			continue
		}
		queue := p.queuedPodDemand(t, kinds, false)
		if len(queue) == 0 {
			continue
		}
		var idle []*podState
		for _, pd := range p.pods {
			if pd.phase == PhaseIdle && pd.tenant == t && pd.claim == nil && pd.tenants[t] && p.same(pd.kind, kinds[0]) {
				idle = append(idle, pd)
			}
		}
		queued := len(queue)
		if t == tenant {
			supply = idle
		} else {
			queued -= len(p.matchPods(t, queue, idle, queued))
		}
		if s.Quota > 0 {
			queued = min(queued, max(s.Quota-p.running(t), 0))
		}
		total += queued
		if t == tenant {
			need += queued
			if queued > 0 {
				demand = append(demand, queue...)
			}
		}
	}
	for _, pd := range p.pods {
		if pd.phase == PhaseWarm && p.matches(pd.id, kinds[0]) && pd.claim == nil {
			total--
			if need > 0 && pd.tenants[tenant] {
				supply = append(supply, pd)
			}
		}
	}
	for pd := range p.matchPods(tenant, demand, supply, need) {
		need--
		if pd.phase == PhaseIdle {
			total--
		}
	}
	return max(total, 0), need
}

type podMatch struct {
	index int
	kind  Kind
}

// Match each logical demand once. A shared issue can use any of its
// queued kinds. Move a previous match when only its pod fits another job.
func (p *Policy) matchPods(tenant string, demand []podDemand, pods []*podState, limit int) map[*podState]podMatch {
	if len(pods) == 0 || limit <= 0 {
		return nil
	}
	slices.SortFunc(pods, func(a, b *podState) int {
		if a.phase != b.phase {
			if a.phase == PhaseIdle {
				return -1
			}
			return 1
		}
		if a.phase == PhaseIdle && !a.since.Equal(b.since) {
			return b.since.Compare(a.since)
		}
		return cmp.Compare(a.seq, b.seq)
	})
	eligible := map[Kind][]*podState{}
	for _, d := range demand {
		for _, k := range d.kinds {
			if _, ok := eligible[k]; ok {
				continue
			}
			eligible[k] = nil
			for _, pd := range pods {
				if p.ready(pd, tenant, k) {
					eligible[k] = append(eligible[k], pd)
				}
			}
		}
	}
	matched := map[*podState]podMatch{}
	var assign func(int, map[int]bool) bool
	assign = func(i int, seen map[int]bool) bool {
		if seen[i] {
			return false
		}
		seen[i] = true
		d := demand[i]
		for _, move := range []bool{false, true} {
			for _, k := range d.kinds {
				for _, pd := range eligible[k] {
					if pd.phase == PhaseIdle && !p.canReuseIdle(k, d.shared) {
						continue
					}
					prev, used := matched[pd]
					if !used || move && assign(prev.index, seen) {
						matched[pd] = podMatch{i, k}
						return true
					}
				}
			}
		}
		return false
	}
	for i := range demand {
		if len(matched) == limit || len(matched) == len(pods) {
			break
		}
		assign(i, map[int]bool{})
	}
	return matched
}

// Queued lists a tenant's queued tasks not claimed yet, of every kind, in
// the order the server would hand them out: priority, then age.
func (p *Policy) Queued(tenant string) []Pending {
	var out []Pending
	for tg, l := range p.pending {
		if tg.Tenant == tenant {
			out = append(out, l.queued...)
		}
	}
	slices.SortFunc(out, comparePending)
	return out
}

// Quota is measured in pods. Siblings on a running pod and a claim
// against that pod consume no additional pod.
func (p *Policy) running(tenant string) int {
	n := p.occupiedPods(tenant)
	for _, ts := range p.waiting {
		if ts.Tenant == tenant {
			n++
		}
	}
	return n
}
