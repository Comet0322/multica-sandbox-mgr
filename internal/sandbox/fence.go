package sandbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
)

var errCreateGone = errors.New("fenced create already ended")

// Take the service fence before reading inventory. The service serializes
// this barrier with writes, so adoption sees every committed old-term
// operation and no outstanding old delivery can subsequently change a row.
func (r *RemoteService) barrier(ctx context.Context) error {
	if !r.cfg.Fenced {
		return nil
	}
	if r.cfg.LeaderTerm == nil || r.cfg.Journal == nil {
		return errors.New("fenced sandbox service needs the dispatch store")
	}
	term := r.cfg.LeaderTerm()
	if term <= 0 {
		return errors.New("no active sandbox manager term")
	}
	r.term = strconv.FormatInt(term, 10)
	code, err := r.call(ctx, http.MethodPost, "/barrier", nil, nil, nil)
	if err != nil || code != http.StatusNoContent {
		r.term = ""
		return fmt.Errorf("sandbox lifecycle barrier requires a fenced service client (HTTP %d): %v", code, err)
	}
	return nil
}

func (sb remoteSandbox) validFence() bool {
	rev, err := strconv.ParseInt(sb.Extensions["revision"], 10, 64)
	gen, gerr := strconv.Atoi(sb.Extensions["generation"])
	return err == nil && rev > 0 && gerr == nil && gen >= 0 && sb.Extensions["runtime"] != ""
}

func (r *RemoteService) transitionHeaders(revision string) map[string]string {
	if !r.cfg.Fenced {
		return nil
	}
	return map[string]string{"X-Sandbox-Revision": revision}
}
