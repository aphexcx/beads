package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// Regression coverage for gf-pu2 finding 2e (the gf-jr0 vs-integrated gate's
// Major at internal/config/yaml_config.go:944; upstream fixed the same
// matcher in 29aba4f8b, #5760): unsetting a key whose value is a nested
// collection commented out only the key's line and left its contents
// indented under a comment — `bd config unset federation.allowed-remote-patterns`
// corrupted config.yaml when a block list followed a sibling
// federation.remote setting, the command reported success, and the next
// configuration load failed.
//
// The fork's patch took the whole value subtree with the key. Since the
// v1.4.0 upmerge the code is upstream's, which settles the same fault the
// other way: a key whose value continues below it is REFUSED with an
// instruction, and nothing is written. These fixtures are the patch's own;
// they stay as the proof that no unset of them can leave config.yaml
// unreadable, which is the behaviour the patch existed for.

func TestCommentOutYamlKeyRefusesABlockValue(t *testing.T) {
	tests := []struct {
		name    string
		content string
		key     string
		// expected is the result for a key upstream unsets; empty for one it
		// refuses.
		expected string
	}{
		{
			// The gate's example: a block list under a nested key, after a
			// sibling scalar.
			name:    "nested block list after a sibling",
			content: "federation:\n  remote: origin\n  allowed-remote-patterns:\n    - file:///*\n    - git+https://*\nother: 1\n",
			key:     "federation.allowed-remote-patterns",
		},
		{
			name:    "nested block mapping",
			content: "dolt:\n  server:\n    host: 127.0.0.1\n    port: 3307\n  mode: server\n",
			key:     "dolt.server",
		},
		{
			// A list whose items sit at the key's own indentation is the
			// key's value too.
			name:    "flat key with a list at its own indentation",
			content: "types.custom:\n- step\n- gate\nother: 1\n",
			key:     "types.custom",
		},
		{
			name:    "flat key with an indented block",
			content: "sync.settings:\n  branch: beads-sync\n  remote: origin\nother: 1\n",
			key:     "sync.settings",
		},
		{
			// A block scalar's body is the key's value.
			name:    "nested block scalar",
			content: "meta:\n  notes: |\n    keep this\n    and this\n  other: 1\n",
			key:     "meta.notes",
		},
		{
			name:    "blank line inside the block, dedent after it",
			content: "a:\n  b:\n    x: 1\n\n    y: 2\n  c: 3\nd: 4\n",
			key:     "a.b",
		},
		{
			// Only a comment after the colon: the value is the block below.
			name:    "comment-only key line opens a block",
			content: "a:\n  b: # list\n    - x\n  c: 2\n",
			key:     "a.b",
		},
		{
			// A scalar value is still one line, as before.
			name:     "nested scalar is one line",
			content:  "federation:\n  remote: origin\n  identity: node-a\n",
			key:      "federation.remote",
			expected: "federation:\n  # remote: origin\n  identity: node-a\n",
		},
		{
			// A trailing comment on the key line does not make a scalar a block.
			name:     "scalar with a trailing comment is one line",
			content:  "a:\n  b: 1 # note\n  c: 2\n",
			key:      "a.b",
			expected: "a:\n  # b: 1 # note\n  c: 2\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := commentOutYamlKey(tt.content, tt.key)
			if tt.expected == "" {
				if err == nil {
					t.Fatalf("commentOutYamlKey(%q) = %q, want a refusal: the value is a block", tt.key, got)
				}
				if !strings.Contains(err.Error(), "cannot unset") {
					t.Errorf("the refusal should say what it declined: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("commentOutYamlKey(%q): %v", tt.key, err)
			}
			if got != tt.expected {
				t.Errorf("commentOutYamlKey() =\n%q\nwant:\n%q", got, tt.expected)
			}
			var node yaml.Node
			if err := yaml.Unmarshal([]byte(got), &node); err != nil {
				t.Errorf("the result does not parse: %v\n%s", err, got)
			}
		})
	}
}

// TestUnsetYamlConfigLeavesAParseableFileAfterABlockValue runs the gate's
// command shape end to end: the unset of a nested block list after a sibling
// scalar is refused, config.yaml is left byte for byte as it was, and both
// the key and its sibling still read back.
func TestUnsetYamlConfigLeavesAParseableFileAfterABlockValue(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	seed := "federation:\n    remote: origin\n    allowed-remote-patterns:\n        - file:///*\n        - git+https://*\ndolt:\n    port: 3307\n"
	if err := os.WriteFile(path, []byte(seed), 0o600); err != nil {
		t.Fatalf("seed: %v", err)
	}
	t.Setenv("BEADS_DIR", dir)
	changed, err := UnsetYamlConfig("federation.allowed-remote-patterns")
	if err == nil {
		t.Fatal("UnsetYamlConfig of a block-valued key returned nil, want the refusal")
	}
	if changed {
		t.Error("UnsetYamlConfig reported a change beside its refusal")
	}
	body, readErr := os.ReadFile(path)
	if readErr != nil {
		t.Fatalf("read: %v", readErr)
	}
	if string(body) != seed {
		t.Fatalf("config.yaml was rewritten despite the refusal:\n%s", body)
	}
	var parsed map[string]any
	if err := yaml.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("config.yaml no longer parses: %v\n%s", err, body)
	}
	if got := GetStringFromDir(dir, "federation.remote"); got != "origin" {
		t.Errorf("the sibling federation.remote = %q, want origin\n%s", got, body)
	}
	if got := GetStringFromDir(dir, "dolt.port"); got != "3307" {
		t.Errorf("the next section's dolt.port = %q, want 3307\n%s", got, body)
	}
}
