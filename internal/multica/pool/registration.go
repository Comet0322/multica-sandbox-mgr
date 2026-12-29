package pool

import (
	"time"

	"sandbox-manager/internal/policy"
	"sandbox-manager/internal/sandbox"
)

// Four missed stock daemon heartbeats. Authenticated traffic alone never
// refreshes a runtime. Use elapsed real time, independent of policy ticks.
const freshness = time.Minute

type registration struct {
	generation int
	seen       map[string]time.Time
}

type RegistrationStats struct {
	Requests, Failures int
	LastFailed         bool
	Seconds            float64
}

func (p *Pool) Stats() RegistrationStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

func active(sp sandbox.PodInfo) bool {
	return sp.State == sandbox.PodStarting || sp.State == sandbox.PodFree || sp.State == sandbox.PodHeld
}

func (p *Pool) currentLocked(pod, ws, id string, refresh bool) bool {
	sp, ok := p.svc.Pod(sandbox.PodID(pod))
	r := p.registered[pod][ws]
	if !ok || !active(sp) || r.generation != sp.Generation {
		return false
	}
	now := p.now()
	for rt, seen := range r.seen {
		if (id == "" || rt == id) && now.Sub(seen) < freshness {
			if refresh {
				r.seen[rt] = now
			}
			return true
		}
	}
	return false
}

func (p *Pool) heartbeat(pod, ws, id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.currentLocked(pod, ws, id, true)
}

func (p *Pool) Registered(pod, ws string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.currentLocked(pod, ws, "", false)
}

func (p *Pool) FilterRuntimes(pod, ws string, ids []string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, id := range ids {
		if p.currentLocked(pod, ws, id, false) {
			out = append(out, id)
		}
	}
	return out
}

func (p *Pool) Runtime(pod string) string { sp, _ := p.svc.Pod(sandbox.PodID(pod)); return sp.Runtime }
func (p *Pool) CanClaim(pod, ws string, kind policy.Kind) bool {
	if f, ok := p.svc.(*sandbox.Fleet); ok {
		runtime := p.cfg.Routes[kind].Runtime
		if runtime == "" || p.Runtime(pod) != runtime || !f.Member(runtime).ListAvailable() {
			return false
		}
	}
	if r, ok := p.svc.(*sandbox.RemoteService); ok && !r.ListAvailable() {
		return false
	}
	return len(p.FilterRuntimes(pod, ws, p.source.RuntimeIDs(ws, kind))) > 0
}

func (p *Pool) Operations() (map[string]int, map[string]sandbox.Retry) {
	if r, ok := p.svc.(*sandbox.Fleet); ok {
		return r.Operations()
	}
	if r, ok := p.svc.(*sandbox.RemoteService); ok {
		return r.Operations()
	}
	return nil, nil
}
