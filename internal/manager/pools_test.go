package manager_test

import (
	"strings"
	"testing"

	"sandbox-manager/internal/manager"
)

func TestPoolConfiguration(t *testing.T) {
	const valid = `[{"runtime":"standard","warm":1,"max":4,"daemons":[{"id":"pool","reuse":"pool","name":"Standard"},{"id":"clean","reuse":"clean","name":"Clean"}]},{"runtime":"gpu","warm":2,"max":3,"daemons":[{"id":"cuda","reuse":"pool","name":"CUDA"}]}]`
	if pools, err := manager.ParsePools(valid); err != nil || len(pools) != 2 {
		t.Fatalf("pools=%v err=%v", pools, err)
	}
	for _, bad := range []string{"null", "[]", valid + "[]", strings.Replace(valid, "gpu", "standard", 1), strings.Replace(valid, "cuda", "clean", 1), strings.Replace(valid, "cuda", "Not Valid", 1), strings.Replace(valid, "Standard", "(invalid)", 1), strings.Replace(valid, "warm", "unknown", 1), strings.Replace(valid, ":2", ":0", 1), strings.Replace(valid, ":4", ":0", 1), strings.Replace(valid, `"reuse":"pool"`, `"reuse":"clean"`, 1)} {
		if _, err := manager.ParsePools(bad); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}
