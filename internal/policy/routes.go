package policy

// Capacity is one runtime's snapshot for this scheduling round.
type Capacity struct{ Live, Starting int }

func (p *Policy) matches(id string, k Kind) bool {
	return len(p.cfg.Routes) == 0 || p.cfg.Runtime(id) == p.cfg.Routes[k].Runtime
}

func (p *Policy) same(a, b Kind) bool { return p.cfg.Routes[a].Runtime == p.cfg.Routes[b].Runtime }

func (p *Policy) clean(k Kind) bool { return k == KindClean || p.cfg.Routes[k].Clean }

func (p *Policy) cleanEnabled(k Kind) bool {
	if len(p.cfg.Routes) == 0 {
		return p.cfg.CleanEnabled
	}
	for id, r := range p.cfg.Routes {
		if r.Clean && p.same(id, k) {
			return true
		}
	}
	return false
}

func (p *Policy) hasRoom(k Kind) bool {
	if r, ok := p.cfg.Routes[k]; ok {
		return p.capacity[r.Runtime].Live < r.Max
	}
	return p.room()
}

func (p *Policy) retryTarget(t Target) Target {
	if len(p.cfg.Routes) == 0 {
		t.Kind = ""
	}
	return t
}

func (p *Policy) local(req ClaimRequest, k Kind) ClaimRequest {
	r, ok := p.cfg.Routes[k]
	if !ok {
		return req
	}
	req.NoCapacity = req.Exhausted[r.Runtime]
	req.Starting = p.capacity[r.Runtime].Starting
	var kinds []Kind
	for _, id := range req.Kinds {
		if p.same(id, k) {
			kinds = append(kinds, id)
		}
	}
	req.Kinds = kinds
	return req
}
