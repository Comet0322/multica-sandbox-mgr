package tasksource

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"sandbox-manager/internal/multica"
)

const skillPoll = 5 * time.Second

type skillRetry struct {
	next  time.Time
	delay time.Duration
}

func (r *skillRetry) fail(now time.Time) {
	r.delay = min(time.Minute, max(skillPoll, r.delay*2))
	r.next = now.Add(r.delay)
}

// One leader loop owns all state. Never wait for disk or the network in
// registration, heartbeat or dispatch. The server fences previous leaders
// by generation even across process restarts.
func (s *Source) SkillLoop(ctx context.Context) {
	if s.cfg.SkillDir == "" {
		return
	}
	var publisher skillSync
	ticker := time.NewTicker(skillPoll)
	defer ticker.Stop()
	for ctx.Err() == nil {
		publisher.reconcile(ctx, s)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type skillSync struct {
	release multica.SkillRelease
	reports map[string]json.RawMessage
	read    skillRetry
	writes  map[string]skillRetry
}

func (p *skillSync) reconcile(ctx context.Context, s *Source) {
	now := s.now()
	if now.Before(p.read.next) {
		return
	}
	pin, reports, err := multica.ReadSkillRelease(s.cfg.SkillDir, s.cfg.Providers, p.release)
	if err != nil {
		p.read.fail(now)
		s.log.Warn("cannot load runtime skills", "retry", p.read.delay, "error", err)
		return
	}
	p.read = skillRetry{}
	if reports != nil {
		p.release, p.reports = pin, reports
		p.writes = make(map[string]skillRetry)
		s.log.Info("loaded runtime skills", "generation", pin.Generation, "image_digest", pin.Image)
	}
	type target struct {
		id    string
		rt    *multica.Runtimes
		retry skillRetry
	}
	var due []target
	live := make(map[string]skillRetry)
	for _, ws := range s.ws.served() {
		for _, set := range ws.sets {
			for _, id := range set.rt.IDs() {
				r := p.writes[id]
				live[id] = r
				if !now.Before(r.next) {
					due = append(due, target{id, set.rt, r})
				}
			}
		}
	}
	p.writes = live
	// Oldest first so even a permanently failing workspace cannot starve
	// another. Bound a pass to 20 calls and four in flight at once.
	slices.SortStableFunc(due, func(a, b target) int { return a.retry.next.Compare(b.retry.next) })
	for batch := range slices.Chunk(due[:min(len(due), 20)], 4) {
		if ctx.Err() != nil {
			return
		}
		var workers sync.WaitGroup
		for i := range batch {
			t := &batch[i]
			workers.Go(func() {
				body := p.reports[t.rt.Provider(t.id)]
				if body == nil {
					return
				} // registration dropped since enumeration
				call, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := t.rt.Conn().PutSkills(call, t.id, body); err != nil {
					t.retry.fail(s.now())
					s.log.Warn("publish runtime skills", "runtime_id", t.id, "generation", pin.Generation, "status", multica.StatusOf(err), "retry", t.retry.delay)
					return
				}
				t.retry = skillRetry{next: s.now().Add(5 * time.Minute)}
			})
		}
		workers.Wait()
		for _, t := range batch {
			p.writes[t.id] = t.retry
		}
	}
}
