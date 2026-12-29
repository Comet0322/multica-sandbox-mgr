package sandbox

import (
	"context"
	"testing"
	"time"

	"sandbox-manager/internal/sandbox/sandboxtest"
)

func TestFleetReconcilesOnlyItsOwnSandboxBudget(t *testing.T) {
	ctx := context.Background()
	f := sandboxtest.New(t)
	fleet := NewFleet()
	for _, runtime := range []string{"a", "b"} {
		cfg := newRemote(t, f.URL, nil).cfg
		cfg.Runtime, cfg.MaxPods = runtime, 1
		if err := fleet.Add(cfg); err != nil {
			t.Fatal(err)
		}
	}
	a, b := fleet.Member("a"), fleet.Member("b")
	f.FailCreates(true)
	a.tick(ctx)
	f.FailCreates(false)
	b.tick(ctx)
	if len(f.Sandboxes()) != 1 || f.Sandboxes()[0].Runtime != "b" {
		t.Fatal("a's failure blocked b")
	}
	a.cfg.Now = func() time.Time { return time.Now().Add(10 * time.Second) }
	a.tick(ctx)
	if len(f.Sandboxes()) != 2 {
		t.Fatal("wrong capacity after retry")
	}
	sb := f.Sandboxes()[0]
	id := PodID(sb.ID)
	fleet.Registered(id)
	if _, err := b.Create(ctx); err != nil {
		t.Fatal(err)
	}
	if err := fleet.Adopt(ctx, []Held{{ID: id, Runtime: "a"}}); err == nil || len(f.Sandboxes()) != 2 {
		t.Fatal("wrong runtime adopted or deleted a sandbox")
	}
	if err := fleet.Delete(ctx, id, AuditLabel{}); err != nil {
		t.Fatal(err)
	}
	// The service can still list the old sandbox after accepting DELETE.
	f.Rewind(sb)
	b.tick(ctx)
	if f.Creates() != 2 || b.roomLocked() {
		t.Fatal("released a deleting sandbox's slot early")
	}
	b.tick(ctx)
	if len(f.Sandboxes()) != 2 || f.Creates() != 3 {
		t.Fatalf("replacement not created once: %d creates", f.Creates())
	}
}
