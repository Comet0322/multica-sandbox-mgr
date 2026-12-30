package policy

import "testing"

func TestMatchIssueAlternatives(t *testing.T) {
	p, err := New(Config{MaxPods: 2, Ready: func(id, tenant string, k Kind) bool { return id == "x" && k == "p" || id == "y" && k == "q" }})
	if err != nil {
		t.Fatal(err)
	}
	x, y := &podState{id: "x", phase: PhaseIdle}, &podState{id: "y", phase: PhaseIdle}
	for _, k := range [][]Kind{{"p", "q"}, {"q", "p"}} {
		match := p.matchPods("D", []podDemand{{k, true}, {[]Kind{"p"}, true}}, []*podState{x, y}, 2)
		if len(match) != 2 || match[x].index != 1 || match[y].kind != "q" {
			t.Fatalf("issue consumed the other job's only pod: %v", match)
		}
	}
}
