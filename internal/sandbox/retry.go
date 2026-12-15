package sandbox

import (
	"fmt"
	"maps"
	"net/http"
	"strconv"
	"time"
)

type serviceError struct {
	status int
	after  string
}

func (e *serviceError) Error() string { return fmt.Sprintf("sandbox service HTTP %d", e.status) }

// Retry is local to one remote client and operation. Listing success cannot
// reset a create failure, or prevent pause and resume reconciliation.
type Retry struct {
	Attempts int
	Until    time.Time
	Message  string
}

func nextRetry(now time.Time, op string, retry Retry, err error) Retry {
	delay := min(time.Minute, 2*time.Second<<min(5, retry.Attempts))
	reason := "transport or invalid response"
	if e, ok := err.(*serviceError); ok {
		reason = e.Error()
		if seconds, err := strconv.ParseUint(e.after, 10, 32); err == nil {
			delay = max(delay, time.Duration(seconds)*time.Second)
		} else if at, err := http.ParseTime(e.after); err == nil {
			delay = max(delay, at.Sub(now))
		}
	}
	retry.Attempts++
	retry.Until = now.Add(delay)
	retry.Message = fmt.Sprintf("%s: %s, retry at %s", op, reason, retry.Until.UTC().Format(time.RFC3339))
	return retry
}

func (r *RemoteService) failedLocked(op string, err error) {
	now := r.cfg.Now()
	retry := nextRetry(now, op, r.retries[op], err)
	r.retries[op] = retry
	r.operationErrors[op]++
	r.ramp = 1
	r.failLocked(Failure{At: now, Phase: PhaseCreate, Kind: FailAPI, What: retry.Message, Advice: adviceAPI})
	r.log.Warn("sandbox service unavailable", "problem", retry.Message)
}

func (r *RemoteService) Operations() (map[string]int, map[string]Retry) {
	defer r.lock()()
	return maps.Clone(r.operationErrors), maps.Clone(r.retries)
}

// ListAvailable fences new claims against a stale inventory. A failed
// create alone leaves already registered pods usable.
func (r *RemoteService) ListAvailable() bool {
	defer r.lock()()
	_, failed := r.retries["list"]
	return !failed
}
