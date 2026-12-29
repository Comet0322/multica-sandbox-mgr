package manager

import (
	"fmt"
	"net/http"
	"strings"
)

// supply counts ready warm and idle pods, not occupied slots tied to an
// issue. If there is a backlog only count pods serving a waiting workspace.
func (m *Manager) supply(v *DispatchView) {
	p := &v.Pool
	waiting := map[string]map[string]bool{}
	for _, ws := range v.Workspaces {
		for _, t := range ws.Tasks {
			if t.State != TaskStarting && t.State != TaskQueued {
				continue
			}
			if waiting[ws.WorkspaceID] == nil {
				waiting[ws.WorkspaceID] = map[string]bool{}
			}
			waiting[ws.WorkspaceID][t.Kind] = true
			p.Waiting++
			if !t.Since.IsZero() {
				p.OldestSeconds = max(p.OldestSeconds, v.At.Sub(t.Since).Seconds())
			}
		}
	}
	if m.real == nil {
		return
	}
	registration := m.real.Stats().LastFailed
	for _, pod := range v.Pods {
		if pod.Phase == PodStarting {
			if sp, ok := m.pool.Pod(pod.ID); ok && !sp.LastSeen.IsZero() {
				registration = true
			}
			continue
		}
		if pod.Phase != PodWarm && pod.Phase != PodIdle {
			continue
		}
		available := false
		for _, ws := range v.Workspaces {
			if ws.Draining || len(waiting) > 0 && waiting[ws.WorkspaceID] == nil || pod.WorkspaceID != "" && pod.WorkspaceID != ws.WorkspaceID {
				continue
			}
			for _, kind := range m.cfg.Runtimes {
				if len(m.cfg.Pools) > 0 && len(waiting) > 0 && !waiting[ws.WorkspaceID][string(kind)] {
					continue
				}
				if m.real.CanClaim(pod.ID, ws.WorkspaceID, kind) {
					available = true
					break
				}
			}
			if available {
				break
			}
		}
		if available {
			p.Dispatchable++
		} else if pod.Phase == PodWarm {
			registration = true
		}
	}
	if p.Waiting == 0 || p.Dispatchable > 0 {
		return
	}
	_, retry := m.real.Operations()
	switch {
	case m.core.StoreProblem() != "":
		p.Blocked, p.Advice = "store", "Check dispatch database writes."
	case len(retry) > 0:
		p.Blocked, p.Advice = "service", "Check sandbox service reachability, throttling and credentials."
	case registration:
		p.Blocked, p.Advice = "registration", "Check daemon registration, heartbeat and workspace runtimes."
	default:
		p.Blocked, p.Advice = "capacity", "Check busy slots, pod budget, service capacity and Kubernetes scheduling."
	}
}

func (m *Manager) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	var out strings.Builder
	defer func() { _, _ = w.Write([]byte(out.String())) }()
	emit := func(name string, value any) { fmt.Fprintf(&out, "sandbox_manager_%s %v\n", name, value) }
	bit := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	v := m.dispatch(m.core.Snapshot())
	p := v.Pool
	emit("leader", 1)
	emit("healthy", bit(m.source.NotReady() == "" && m.core.StoreProblem() == "" && p.Broken == ""))
	emit("pod_budget", p.Max)
	emit("pods_live", p.Live)
	emit("pods_dispatchable", p.Dispatchable)
	emit("pods_starting", p.Starting)
	emit("queued", v.Totals.Queued)
	emit("waiting", p.Waiting)
	emit("oldest_wait_seconds", p.OldestSeconds)
	emit("leased", v.Totals.Leased)
	for _, reason := range []string{"service", "registration", "capacity", "store"} {
		emit(fmt.Sprintf(`blocked{reason=%q}`, reason), bit(p.Blocked == reason))
	}
	if m.real == nil {
		return
	}
	stats := m.real.Stats()
	emit("registration_failures_total", stats.Failures)
	emit("registration_seconds_count", stats.Requests)
	emit("registration_seconds_sum", stats.Seconds)
	counts, retry := m.real.Operations()
	for _, op := range []string{"list", "create", "pause", "resume", "delete", "renew", "metadata"} {
		emit(fmt.Sprintf(`service_errors_total{operation=%q}`, op), counts[op])
		if op == "list" || op == "create" {
			emit(fmt.Sprintf(`retry_seconds{operation=%q}`, op), max(0, retry[op].Until.Sub(v.At).Seconds()))
		}
	}
}
