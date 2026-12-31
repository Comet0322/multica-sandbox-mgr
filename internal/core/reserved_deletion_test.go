package core_test

import (
	"fmt"
	"sandbox-manager/internal/core"
	"sandbox-manager/internal/policy"
	"testing"
	"time"
)

type restoreInventory struct {
	*fakePool
	reserved bool
}

func (p restoreInventory) Pods() []core.PodInfo {
	rows := p.fakePool.Pods()
	for i := range rows {
		if rows[i].ID == "b0" {
			rows[i].State = core.PodPaused
			rows[i].ReservedDeletion = p.reserved
		}
	}
	return rows
}

func TestConfirmedRestoreDoesNotLeaveASecondVacancy(t *testing.T) {
	for _, reserved := range []bool{false, true} {
		r := newRig(t, core.Config{MaxPods: 20}, tenant("a", policy.TenantSettings{Weight: 2, Guarantee: 2, LendingLimit: 1}), tenant("b", policy.TenantSettings{}), tenant("c", policy.TenantSettings{Quota: 2}), tenant("d", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}), tenant("e", policy.TenantSettings{}))
		add := func(z string, i int) {
			id := fmt.Sprintf("%s%d", z, i)
			r.pool.add(id, "a", "b", "c", "d", "e")
			r.source.add(z, id, z, 0)
			r.dispatch()
			if r.next(id) != id {
				t.Fatal(id)
			}
		}
		for i, n := range []int{7, 2, 2, 4, 5} {
			for j := range n {
				add("abcde"[i:i+1], j)
			}
		}
		r.core.TaskEnded("e0", "e0", "done")
		for i, n := range []int{2, 12, 14, 0, 10} {
			z := "abcde"[i : i+1]
			for j := range n {
				age := time.Second
				if z == "b" {
					age = 0
				}
				r.source.add(z, fmt.Sprintf("new%s%d", z, j), z, age)
			}
		}
		r.core.Connect(r.source, restoreInventory{r.pool, reserved})
		r.dispatch()
		_, backs := r.pool.snapshot()
		if reserved {
			if len(backs) != 1 || r.next("e0") != "" {
				t.Fatal(backs)
			}
		} else if len(backs) != 0 || r.next("e0") != "newe0" {
			t.Fatal(backs)
		}
	}
}
