package multica

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"regexp"
	"strings"
	"unicode/utf8"

	strict "sigs.k8s.io/json"
)

// SkillRelease is the trusted operator pin, separate from the scanner output.
type SkillRelease struct {
	Image      string `json:"image_digest"`
	Config     string `json:"config_digest"`
	Inventory  string `json:"inventory_digest"`
	Generation int64  `json:"generation"`
}

type skillSummary struct {
	Key         string `json:"key"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	SourcePath  string `json:"source_path"`
	Provider    string `json:"provider"`
	Root        string `json:"root,omitempty"`
	Plugin      string `json:"plugin,omitempty"`
	CanDisable  bool   `json:"can_disable,omitempty"`
	FileCount   int    `json:"file_count"`
}

func (s skillSummary) valid(provider string) bool {
	switch s.Root {
	case "", "provider", "universal", "plugin":
	default:
		return false
	}
	return s.Provider == provider && strings.TrimSpace(s.Name) != "" && strings.TrimSpace(s.SourcePath) != "" && s.FileCount > 0 &&
		s.Key != "" && strings.TrimSpace(s.Key) == s.Key && path.Clean(s.Key) == s.Key && !path.IsAbs(s.Key) && !strings.HasPrefix(s.Key, "..") && s.Key != "."
}

type mcpSummary struct {
	Name      string `json:"name"`
	Transport string `json:"transport"`
	Source    string `json:"source"`
	Enabled   *bool  `json:"enabled"`
}

var mcpName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)

func (p providerSkills) validMCP(provider string) bool {
	if p.MCPServers == nil && p.MCPSupported == nil {
		return true
	}
	var servers []mcpSummary
	var supported *bool
	if json.Unmarshal(p.MCPSupported, &supported) != nil || supported == nil {
		return false
	}
	if problems, err := strict.UnmarshalStrict(p.MCPServers, &servers); err != nil || len(problems) != 0 || servers == nil || len(servers) > 256 || !*supported && len(servers) > 0 {
		return false
	}
	seen := make(map[string]bool, len(servers))
	for _, server := range servers {
		if !mcpName.MatchString(server.Name) || seen[server.Name] || server.Enabled == nil {
			return false
		}
		seen[server.Name] = true
		switch server.Transport {
		case "stdio", "http", "sse", "unknown":
		default:
			return false
		}
		if server.Source != "User config" {
			name, ok := strings.CutPrefix(server.Source, "Claude Plugin · ")
			if provider != "claude" || !ok || !mcpName.MatchString(name) {
				return false
			}
		}
	}
	return true
}

type providerSkills struct {
	// RawMessage distinguishes omitted legacy fields from explicit nulls.
	// Only forward the pair after strict decoding into the summary allowlist.
	MCPServers   json.RawMessage `json:"mcp_servers,omitempty"`
	MCPSupported json.RawMessage `json:"mcp_supported,omitempty"`
	Supported    *bool           `json:"supported"`
	Skills       []skillSummary  `json:"skills"`
}

var shaDigest = regexp.MustCompile("^sha256:[0-9a-f]{64}$")

func readSkillsFile(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(b)) > limit || !utf8.Valid(b) {
		return nil, fmt.Errorf("cannot read %s within limits", name)
	}
	return b, nil
}

// ReadSkillRelease builds all provider reports before exposing any of them.
// A nil map on success means the previously verified pin is unchanged.
func ReadSkillRelease(dir string, providers []string, previous SkillRelease) (SkillRelease, map[string]json.RawMessage, error) {
	var pin SkillRelease
	root, err := os.OpenRoot(dir)
	if err != nil {
		return pin, nil, err
	}
	defer root.Close()
	data, err := readSkillsFile(root, "release.json", 4096)
	if err != nil {
		return pin, nil, err
	}
	if problems, err := strict.UnmarshalStrict(data, &pin); err != nil || len(problems) != 0 || pin.Generation <= 0 || !shaDigest.MatchString(pin.Image) || !shaDigest.MatchString(pin.Config) || !shaDigest.MatchString(pin.Inventory) {
		return pin, nil, errors.New("invalid skill release pin")
	}
	if pin == previous {
		return pin, nil, nil
	}
	if pin.Generation <= previous.Generation {
		return pin, nil, errors.New("stale or conflicting skill generation")
	}
	data, err = readSkillsFile(root, "inventory.json", 4<<20)
	if err != nil {
		return pin, nil, err
	}
	if fmt.Sprintf("sha256:%x", sha256.Sum256(data)) != pin.Inventory {
		return pin, nil, errors.New("skill inventory checksum mismatch")
	}
	var inventory struct {
		Image     string                    `json:"image_digest"`
		Config    string                    `json:"config_digest"`
		Providers map[string]providerSkills `json:"providers"`
	}
	if problems, err := strict.UnmarshalStrict(data, &inventory); err != nil || len(problems) != 0 || inventory.Image != pin.Image || inventory.Config != pin.Config || len(providers) == 0 || len(inventory.Providers) != len(providers) {
		return pin, nil, errors.New("invalid skill inventory or wrong release")
	}
	reports := make(map[string]json.RawMessage, len(providers))
	combined := inventory.Providers[providers[0]].MCPServers != nil
	for _, provider := range providers {
		p := inventory.Providers[provider]
		if p.Supported == nil || p.Skills == nil || !*p.Supported && len(p.Skills) != 0 || reports[provider] != nil {
			return pin, nil, errors.New("incomplete skill inventory")
		}
		if (p.MCPServers != nil) != combined || !p.validMCP(provider) {
			return pin, nil, errors.New("invalid or incomplete MCP inventory")
		}
		seen := map[string]bool{}
		for _, skill := range p.Skills {
			if !skill.valid(provider) || seen[skill.Key] {
				return pin, nil, errors.New("invalid skill summary or duplicate key")
			}
			seen[skill.Key] = true
		}
		body, err := json.Marshal(struct {
			Image      string `json:"image_digest"`
			Generation int64  `json:"generation"`
			providerSkills
		}{pin.Image, pin.Generation, p})
		if err != nil || len(body) > 1<<20 {
			return pin, nil, errors.New("invalid or oversized skill report")
		}
		reports[provider] = body
	}
	return pin, reports, nil
}

// PutSkills authenticates exactly as this workspace's registration does.
func (c *Conn) PutSkills(ctx context.Context, id string, body json.RawMessage) error {
	return c.call(ctx, http.MethodPut, "/api/daemon/runtimes/"+url.PathEscape(id)+"/local-skills/snapshot", body, nil)
}
