package multica

import (
	"context"
	"errors"
	"net/http"
	"slices"
)

// QueueRevision changes whenever the authoritative registration changes.
func (r *Runtimes) QueueRevision() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.revision
}

// QueueIDs uses the live registration when present. Otherwise it discovers
// existing rows of this account and daemon in this workspace. These IDs
// are for reading demand only.
func (r *Runtimes) QueueIDs(ctx context.Context) ([]string, error) {
	if ids := r.IDs(); len(ids) != 0 {
		return ids, nil
	}
	owner, err := r.conn.AccountID(ctx)
	if err != nil {
		return nil, err
	}
	daemon := r.daemonID()
	if r.client.KnownIdentity() == "" {
		return nil, errors.New("queue daemon identity unresolved")
	}
	var rows []struct {
		ID        string  `json:"id"`
		Provider  string  `json:"provider"`
		Owner     string  `json:"owner_id"`
		Workspace string  `json:"workspace_id"`
		Daemon    string  `json:"daemon_id"`
		Mode      string  `json:"runtime_mode"`
		Profile   *string `json:"profile_id"`
	}
	err = r.conn.callWith(ctx, map[string]string{"X-Workspace-ID": r.cfg.WorkspaceID}, http.MethodGet, "/api/runtimes?owner=me", nil, &rows)
	if err != nil {
		return nil, err
	}
	providers := map[string]bool{}
	var ids []string
	for _, row := range rows {
		if row.Owner != owner || row.Workspace != r.cfg.WorkspaceID || row.Daemon != daemon || row.Mode != RuntimeMode || row.Profile != nil {
			continue
		}
		if len(r.cfg.Providers) > 0 && !slices.Contains(r.cfg.Providers, row.Provider) {
			continue
		}
		if row.ID == "" || row.Provider == "" || providers[row.Provider] || slices.Contains(ids, row.ID) {
			return nil, errors.New("ambiguous queue runtime mapping")
		}
		providers[row.Provider] = true
		ids = append(ids, row.ID)
	}
	for _, provider := range r.cfg.Providers {
		if !providers[provider] {
			return nil, errors.New("incomplete queue runtime mapping")
		}
	}
	if len(ids) == 0 {
		return nil, errors.New("queue runtime mapping unavailable")
	}
	return ids, nil
}
