package core

import (
	"testing"
	"time"
)

func TestQueueFreshnessHardLimit(t *testing.T) {
	start := time.Now()
	c := Core{cfg: Config{DispatchInterval: time.Second}}
	for _, age := range []time.Duration{
		time.Second, time.Second + time.Nanosecond,
		1008 * time.Millisecond, 1024 * time.Millisecond, 1101 * time.Millisecond,
	} {
		if got := c.queueFresh(queueRead{ok: true, started: start}, start.Add(age)); got != (age <= time.Second) {
			t.Errorf("age %s: fresh=%v", age, got)
		}
	}
	c.cfg.DispatchInterval = 250 * time.Millisecond
	if c.queueFresh(queueRead{ok: true, started: start}, start.Add(451*time.Millisecond)) {
		t.Fatal("shorter existing deadline must still apply")
	}
	if c.queueFresh(queueRead{started: start}, start) {
		t.Fatal("failed read treated as fresh")
	}
}
