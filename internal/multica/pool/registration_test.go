package pool

import (
	"testing"
	"time"

	"sandbox-manager/internal/sandbox"
)

type registrationService struct {
	Service
	info sandbox.PodInfo
}

func (s *registrationService) Pod(sandbox.PodID) (sandbox.PodInfo, bool) { return s.info, true }

func TestHeartbeatOnlyRefreshesCurrentRegisteredRuntime(t *testing.T) {
	now := time.Now()
	svc := &registrationService{info: sandbox.PodInfo{State: sandbox.PodHeld, Generation: 1}}
	p := &Pool{svc: svc, now: func() time.Time { return now }, registered: map[string]map[string]registration{
		"pod": {"a": {generation: 1, seen: map[string]time.Time{"x": now, "y": now}}},
	}}
	now = now.Add(45 * time.Second)
	if p.heartbeat("pod", "b", "x") || p.heartbeat("pod", "a", "z") || !p.heartbeat("pod", "a", "x") {
		t.Fatal("heartbeat accepted outside registration or refused current runtime")
	}
	now = now.Add(30 * time.Second)
	if ids := p.FilterRuntimes("pod", "a", []string{"x", "y"}); len(ids) != 1 || ids[0] != "x" || p.heartbeat("pod", "a", "y") {
		t.Fatal("expired runtime survived")
	}
	svc.info.State = sandbox.PodResuming
	svc.info.Registering = true
	if p.Registered("pod", "a") {
		t.Fatal("provisional registration used before running")
	}
	svc.info.State = sandbox.PodHeld
	svc.info.Generation++
	if p.Registered("pod", "a") || p.heartbeat("pod", "a", "x") {
		t.Fatal("old generation survived")
	}
}
