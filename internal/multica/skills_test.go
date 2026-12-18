package multica

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSkillRelease(t *testing.T) {
	dir := t.TempDir()
	image := "sha256:" + strings.Repeat("1", 64)
	config := "sha256:" + strings.Repeat("2", 64)
	providers := []string{"claude", "codex"}
	good := fmt.Sprintf(`{"image_digest":%q,"config_digest":%q,"providers":{"claude":{"supported":true,"skills":[{"key":"abc","name":"abc","description":"first","source_path":"~/.claude/skills/abc","provider":"claude","root":"provider","can_disable":true,"file_count":1}]},"codex":{"supported":false,"skills":[]}}}`, image, config)
	write := func(raw string, gen int64) SkillRelease {
		t.Helper()
		pin := SkillRelease{image, config, fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(raw))), gen}
		data, _ := json.Marshal(pin)
		for name, b := range map[string][]byte{"release.json": data, "inventory.json": []byte(raw)} {
			if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
				t.Fatal(err)
			}
		}
		return pin
	}
	want := write(good, 2)
	pin, reports, err := ReadSkillRelease(dir, providers, SkillRelease{})
	if err != nil || pin != want || string(reports["codex"]) != fmt.Sprintf(`{"image_digest":%q,"generation":2,"supported":false,"skills":[]}`, image) || string(reports["claude"]) != fmt.Sprintf(`{"image_digest":%q,"generation":2,"supported":true,"skills":[{"key":"abc","name":"abc","description":"first","source_path":"~/.claude/skills/abc","provider":"claude","root":"provider","can_disable":true,"file_count":1}]}`, image) {
		t.Fatalf("release %+v reports %s: %v", pin, reports, err)
	}
	if _, again, err := ReadSkillRelease(dir, providers, pin); err != nil || again != nil {
		t.Fatalf("unchanged: %s %v", again, err)
	}
	for _, tc := range []struct{ name, old, new string }{
		{"wrong image", image, config}, {"wrong config", config, image}, {"missing provider", "codex", "other"},
		{"missing supported", `"supported":false,`, ""}, {"null skills", "[]", "null"}, {"missing skills", `,"skills":[]`, ""},
		{"unsupported with skills", "true", "false"}, {"unknown field", `"description"`, `"body"`}, {"duplicate key", `"name":`, `"name":"b","name":`},
		{"duplicate key in summaries", `"file_count":1}`, `"file_count":1},{"key":"abc","name":"def","provider":"claude","source_path":"~/def","file_count":1}`},
		{"wrong provider", `"provider":"claude"`, `"provider":"codex"`}, {"untrusted path", "abc", "../x"}, {"no files", `"file_count":1`, `"file_count":0`}, {"blank name", `"name":"abc"`, `"name":" "`}, {"partial", "}}}", "}}"}, {"trailing", "}}}", "}}}{}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write(strings.Replace(good, tc.old, tc.new, 1), 3)
			if _, out, err := ReadSkillRelease(dir, providers, pin); err == nil || out != nil {
				t.Fatalf("accepted %s", out)
			}
		})
	}
	const server = `{"name":"shared","transport":"stdio","source":"Claude Plugin · tools","enabled":false}`
	combined := strings.Replace(good, `"skills":[{`, `"mcp_supported":true,"mcp_servers":[`+server+`],"skills":[{`, 1)
	combined = strings.Replace(combined, `"skills":[]`, `"skills":[],"mcp_supported":false,"mcp_servers":[]`, 1)
	write(combined, 3)
	_, out, err := ReadSkillRelease(dir, providers, pin)
	if err != nil || !strings.Contains(string(out["claude"]), server) || !strings.Contains(string(out["codex"]), `"mcp_servers":[],"mcp_supported":false`) {
		t.Fatal("missing combined snapshot", err)
	}
	for _, tc := range []struct{ old, new string }{
		{`"mcp_supported":true,`, ""}, {`"mcp_servers":[` + server + `],`, ""},
		{`"mcp_supported":true`, `"mcp_supported":null`}, {`"mcp_servers":[]`, `"mcp_servers":null`},
		{`,"mcp_supported":false,"mcp_servers":[]`, ""}, {`"mcp_supported":true`, `"mcp_supported":false`},
		{server, server + "," + server}, {"shared", strings.Repeat("x", 129)}, {"shared", "https://secret"},
		{"stdio", "command"}, {"Claude Plugin · tools", "Bearer secret"}, {`"enabled":false`, `"enabled":null`},
		{`"enabled":false`, `"enabled":false,"enabled":true`}, {`"enabled":false`, `"enabled":false,"url":"secret"`},
	} {
		write(strings.Replace(combined, tc.old, tc.new, 1), 4)
		if _, out, err := ReadSkillRelease(dir, providers, pin); err == nil || out != nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("invalid MCP replacement of %s accepted or leaked", tc.old)
		}
	}
	for _, gen := range []int64{0, 1, 2} {
		write(strings.Replace(good, "first", "changed", 1), gen)
		if _, _, err := ReadSkillRelease(dir, providers, pin); err == nil {
			t.Errorf("accepted stale/conflicting %d", gen)
		}
	}
	write(good, 3)
	if err := os.WriteFile(filepath.Join(dir, "inventory.json"), []byte(good+" "), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadSkillRelease(dir, providers, pin); err == nil {
		t.Error("accepted checksum mismatch")
	}
}
