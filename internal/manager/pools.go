package manager

import (
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"

	"sandbox-manager/internal/multica"
	"sandbox-manager/internal/multica/tasksource"
	"sandbox-manager/internal/policy"
)

// A service runtime is one physical budget. Its registrations are the
// logical queues persisted in the existing task and pod kind columns.
type RuntimePool struct {
	Runtime string   `json:"runtime"`
	Warm    int      `json:"warm"`
	Max     int      `json:"max"`
	Daemons []Daemon `json:"daemons"`
}

type Daemon struct {
	ID     policy.Kind `json:"id"`
	Reuse  policy.Kind `json:"reuse"`
	Name   string      `json:"name"`
	Device string      `json:"device,omitempty"`
}

var poolID = regexp.MustCompile("^[a-z][a-z0-9-]{0,62}$")

func ParsePools(raw string) ([]RuntimePool, error) {
	var pools []RuntimePool
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&pools); err != nil {
		return nil, err
	}
	if d.Decode(new(any)) != io.EOF || len(pools) == 0 {
		return nil, fmt.Errorf("expected one nonempty array")
	}
	_, err := routes(pools)
	return pools, err
}

func routes(pools []RuntimePool) (map[policy.Kind]policy.Route, error) {
	out := map[policy.Kind]policy.Route{}
	seen := map[string]bool{}
	total := 0
	for _, p := range pools {
		if !poolID.MatchString(p.Runtime) || seen[p.Runtime] || p.Warm < 1 || p.Max < p.Warm || len(p.Daemons) == 0 || p.Max > int(^uint(0)>>1)-total {
			return nil, fmt.Errorf("invalid or duplicate runtime %q (need daemons and 1 <= warm <= max)", p.Runtime)
		}
		total += p.Max
		seen[p.Runtime] = true
		for _, d := range p.Daemons {
			incumbent := d.ID == policy.KindPool || d.ID == policy.KindClean
			validReuse := d.Reuse == policy.KindPool || d.Reuse == policy.KindClean
			if !poolID.MatchString(string(d.ID)) || out[d.ID].Runtime != "" || strings.TrimSpace(d.Name) == "" || !validReuse || incumbent && d.ID != d.Reuse {
				return nil, fmt.Errorf("invalid or duplicate daemon %q (need name and reuse pool or clean, preserving incumbent policies)", d.ID)
			}
			if err := (multica.Machine{Name: d.Name, DeviceName: d.Device}).Check(); err != nil {
				return nil, err
			}
			out[d.ID] = policy.Route{Runtime: p.Runtime, Max: p.Max, Clean: d.Reuse == policy.KindClean}
		}
	}
	return out, nil
}

func (c Config) registrations() []tasksource.RuntimeSet {
	var sets []tasksource.RuntimeSet
	for _, p := range c.Pools {
		for _, d := range p.Daemons {
			sets = append(sets, tasksource.RuntimeSet{Kind: d.ID, Runtime: p.Runtime, Machine: multica.Machine{Name: d.Name, DeviceName: d.Device}})
		}
	}
	if len(sets) > 0 {
		return sets
	}
	for _, k := range c.Runtimes {
		machine := c.Pool
		if k == policy.KindClean {
			machine = c.Clean
		}
		sets = append(sets, tasksource.RuntimeSet{Kind: k, Machine: machine})
	}
	return sets
}
