package sandbox

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// Fleet runs independent reconciliation loops against one service and
// one instance. Only the service's runtime field determines ownership.
type Fleet struct {
	*RemoteService // shared stateless API calls (including LivePods' transport)
	members        map[string]*RemoteService
}

func NewFleet() *Fleet {
	return &Fleet{members: map[string]*RemoteService{}}
}

func (f *Fleet) Add(cfg RemoteConfig) error {
	cfg.partitioned = true
	r, err := NewRemote(cfg)
	if err != nil {
		return err
	}
	if f.RemoteService == nil {
		f.RemoteService = r
	}
	f.members[cfg.Runtime] = r
	return nil
}

func (f *Fleet) Run(ctx context.Context) {
	for _, r := range f.members {
		go r.Run(ctx)
	}
	<-ctx.Done()
}

func (f *Fleet) Member(runtime string) *RemoteService { return f.members[runtime] }

func (f *Fleet) owner(id PodID) *RemoteService {
	for _, r := range f.members {
		if _, ok := r.Pod(id); ok {
			return r
		}
	}
	return nil
}

func (f *Fleet) Pod(id PodID) (PodInfo, bool) {
	for _, r := range f.members {
		if p, ok := r.Pod(id); ok {
			p.Runtime = r.cfg.Runtime
			return p, true
		}
	}
	return PodInfo{}, false
}

func (f *Fleet) Authenticate(ticket string) (PodID, bool) {
	for _, r := range f.members {
		if id, ok := r.Authenticate(ticket); ok {
			return id, true
		}
	}
	return "", false
}

func (f *Fleet) Registered(id PodID) {
	if r := f.owner(id); r != nil {
		r.Registered(id)
	}
}

func (f *Fleet) Delete(ctx context.Context, id PodID, label AuditLabel) error {
	if r := f.owner(id); r != nil {
		return r.Delete(ctx, id, label)
	}
	return nil
}

func (f *Fleet) MarkTask(ctx context.Context, id PodID, task string) error {
	if r := f.owner(id); r != nil {
		return r.MarkTask(ctx, id, task)
	}
	return fmt.Errorf("unknown sandbox %s", id)
}

func (f *Fleet) Pause(ctx context.Context, id PodID) error {
	if r := f.owner(id); r != nil {
		return r.Pause(ctx, id)
	}
	return fmt.Errorf("unknown sandbox %s", id)
}

// TryResumeAfterPause reserves capacity only on the owner's backing.
func (f *Fleet) TryResumeAfterPause(id PodID) bool {
	r := f.owner(id)
	return r != nil && r.TryResumeAfterPause(id)
}

func (f *Fleet) Resume(ctx context.Context, id PodID) error {
	if r := f.owner(id); r != nil {
		return r.Resume(ctx, id)
	}
	return fmt.Errorf("unknown sandbox %s", id)
}

func (f *Fleet) Create(context.Context) (PodID, error) { return "", ErrNoCapacity }

func (f *Fleet) Want(int) {}

func (f *Fleet) Inventory() Inventory {
	inv := Inventory{FailureCounts: map[FailureKind]int{}}
	var problems []string
	for runtime, r := range f.members {
		v := r.Inventory()
		for _, pd := range v.Pods {
			pd.Runtime = runtime
			inv.Pods = append(inv.Pods, pd)
		}
		inv.PrunedTotal += v.PrunedTotal
		inv.Failures = append(inv.Failures, v.Failures...)
		for k, n := range v.FailureCounts {
			inv.FailureCounts[k] += n
		}
		if v.Problem != "" {
			problems = append(problems, runtime+": "+v.Problem)
		}
	}
	sort.Strings(problems)
	inv.Problem = strings.Join(problems, "; ")
	sort.Slice(inv.Pods, func(i, j int) bool { return inv.Pods[i].CreatedAt.Before(inv.Pods[j].CreatedAt) })
	return inv
}

func (f *Fleet) Operations() (map[string]int, map[string]Retry) {
	counts, retries := map[string]int{}, map[string]Retry{}
	for _, r := range f.members {
		c, v := r.Operations()
		for k, n := range c {
			counts[k] += n
		}
		for k, x := range v {
			if retries[k].Until.Before(x.Until) {
				retries[k] = x
			}
		}
	}
	return counts, retries
}

func (f *Fleet) Adopt(ctx context.Context, held []Held) error {
	if err := f.barrier(ctx); err != nil {
		return err
	}
	for _, member := range f.members {
		member.term = f.term
	}
	if err := f.restoreCreates(ctx, f.members); err != nil {
		return err
	}
	all, err := f.listHeld(ctx, held)
	if err != nil {
		return err
	}
	groups := map[string]map[string]remoteSandbox{}
	for id, sb := range all {
		runtime := sb.Extensions["runtime"]
		if f.members[runtime] == nil {
			return fmt.Errorf("sandbox %s has unconfigured runtime %q; drain before removal", id, runtime)
		}
		if groups[runtime] == nil {
			groups[runtime] = map[string]remoteSandbox{}
		}
		groups[runtime][id] = sb
	}
	for runtime, r := range f.members {
		r.adopt(ctx, held, groups[runtime])
	}
	return nil
}

func (f *Fleet) LivePods(ctx context.Context) *LivePods { return f.livePods(ctx, f.Pod) }

func (f *Fleet) ExpectResume(id PodID) {
	if r := f.owner(id); r != nil {
		r.ExpectResume(id)
	}
}

func (f *Fleet) CancelResumeRetry(id PodID) {
	if r := f.owner(id); r != nil {
		r.CancelResumeRetry(id)
	}
}
