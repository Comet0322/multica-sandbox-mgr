package core

import (
	"context"
	"slices"
	"sync"
	"time"

	"sandbox-manager/internal/policy"
)

// queueSource is optional. Legacy sources continue to read and schedule
// only their claimable tenants.
type queueSource interface {
	QueueTenants() []string
	QueueVersion(string, policy.Kind) any
	RegisteredTarget(string, policy.Kind) bool
}

const (
	queueReadWindow  = 200 * time.Millisecond
	queueParallelism = 8
	queueMaxAge      = time.Second
)

type queueRead struct {
	version   any
	started   time.Time
	ok        bool
	newDemand bool
}

func (c *Core) queueTargets(source queueSource, changedOnly bool) []policy.Target {
	c.mu.Lock()
	defer c.mu.Unlock()
	var targets []policy.Target
	for _, tenant := range c.servedLocked(source.QueueTenants()) {
		for _, kind := range c.cfg.Kinds {
			tg := policy.Target{Tenant: tenant, Kind: kind}
			previous := c.queueReads[tg]
			if !changedOnly || previous.version != source.QueueVersion(tenant, kind) {
				targets = append(targets, tg)
			}
		}
	}
	if !changedOnly && len(targets) > queueParallelism {
		// Rotate only read admission, leaving the policy order unchanged.
		first := c.queueCursor % len(targets)
		c.queueCursor = (first + queueParallelism) % len(targets)
		return slices.Concat(targets[first:], targets[:first])
	}
	return targets
}

// readQueues bounds both parallelism and time spent waiting. Each successful
// read is installed independently while the same mapping is still current.
func (c *Core) readQueues(ctx context.Context, source queueSource, targets []policy.Target) {
	ctx, cancel := context.WithTimeout(ctx, queueReadWindow)
	defer cancel()
	jobs := make(chan policy.Target, len(targets))
	for _, tg := range targets {
		jobs <- tg
	}
	close(jobs)
	var workers sync.WaitGroup
	for range min(queueParallelism, len(targets)) {
		workers.Go(func() {
			for tg := range jobs {
				readCtx, cancel := context.WithTimeout(ctx, queueReadWindow/2)
				c.readQueue(readCtx, source, tg)
				cancel()
			}
		})
	}
	workers.Wait()
}

func (c *Core) readQueue(ctx context.Context, source queueSource, tg policy.Target) queueRead {
	read := queueRead{version: source.QueueVersion(tg.Tenant, tg.Kind), started: time.Now()}
	var list []policy.Pending
	var err error
	if ctx.Err() == nil && read.version != nil {
		list, err = c.source.Pending(ctx, tg.Tenant, tg.Kind)
		c.timePending.since(read.started)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isDeposedLocked() || c.tenants[tg.Tenant] == nil || c.tenants[tg.Tenant].removed {
		return queueRead{}
	}
	if c.queueReads == nil {
		c.queueReads = make(map[policy.Target]queueRead)
	}
	// Do not publish a superseded response, even if the response was empty.
	if current := c.queueReads[tg]; current.started.After(read.started) {
		return queueRead{}
	}
	read.ok = err == nil && ctx.Err() == nil && read.version != nil &&
		read.version == source.QueueVersion(tg.Tenant, tg.Kind)
	if !read.ok {
		c.queueReads[tg] = read
		c.policy.PendingUnknown(tg.Tenant, tg.Kind)
		return read
	}
	for _, task := range list {
		if task.Status == policy.StatusQueued && c.taskLocked(task.ID) == nil {
			read.newDemand = true
			break
		}
	}
	c.queueReads[tg] = read
	c.policy.PendingChanged(tg.Tenant, tg.Kind, list)
	return read
}

// expireQueuesLocked also invalidates lists for mappings that changed since
// the last read. A previously empty list can no longer justify lending.
func (c *Core) queueFresh(read queueRead, now time.Time) bool {
	age := now.Sub(read.started)
	return read.ok && age >= 0 && age <= min(queueMaxAge, c.cfg.DispatchInterval+queueReadWindow)
}

func (c *Core) expireQueuesLocked(source queueSource) []policy.Target {
	now := time.Now()
	var expired []policy.Target
	for tg, read := range c.queueReads {
		version := source.QueueVersion(tg.Tenant, tg.Kind)
		if version == nil {
			delete(c.queueReads, tg)
		}
		if version != read.version || !c.queueFresh(read, now) {
			c.policy.PendingUnknown(tg.Tenant, tg.Kind)
			if version != nil && version == read.version && read.ok {
				expired = append(expired, tg)
			}
		}
	}
	// Use stable order for admission under the bounded read deadline.
	slices.SortFunc(expired, func(a, b policy.Target) int {
		if a.Tenant != b.Tenant {
			if a.Tenant < b.Tenant {
				return -1
			}
			return 1
		}
		if a.Kind < b.Kind {
			return -1
		}
		if a.Kind > b.Kind {
			return 1
		}
		return 0
	})
	return expired
}
