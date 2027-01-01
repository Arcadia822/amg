package api

import (
	"strings"
	"testing"
)

func TestBuiltinToolDefinitionsCoverCoreAndAppTools(t *testing.T) {
	entries := ToolEntriesFromDefinitions(BuiltinToolDefinitions())
	seen := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if seen[entry.Name] {
			t.Fatalf("duplicate tool definition %q", entry.Name)
		}
		seen[entry.Name] = true
	}

	required := []string{
		"amg_apps",
		"amg_subscribe",
		"amg_send",
		"amg_dm_open",
		"amg_dm_list",
		"amg_dm_send",
		"amg_dm_messages",
		"amg_dm_close",
		"amg_group_create",
		"amg_inbox_create",
		"amg_inbox_list",
		"amg_timer_set",
		"amg_timer_cancel",
		"amg_timer_list",
		"amg_task_create",
		"amg_task_update",
		"amg_task_message",
	}
	for _, name := range required {
		if !seen[name] {
			t.Errorf("missing built-in tool %q in BuiltinToolDefinitions()", name)
		}
	}
}

func TestRenderToolsMarkdownDeterministicAndSorted(t *testing.T) {
	defs := BuiltinToolDefinitions()
	first := RenderToolsMarkdown(defs)
	second := RenderToolsMarkdown(defs)
	if first != second {
		t.Fatal("RenderToolsMarkdown is not deterministic across repeated calls")
	}
	if !strings.HasSuffix(first, "\n") {
		t.Fatal("RenderToolsMarkdown output must end with a newline")
	}
	if strings.Contains(first, "| `$defs` |") {
		t.Fatal("internal $defs key leaked into generated parameter table")
	}

	entries := ToolEntriesFromDefinitions(defs)
	for i := 1; i < len(entries); i++ {
		if entries[i-1].Name >= entries[i].Name {
			t.Fatalf("entries not strictly sorted: %q >= %q", entries[i-1].Name, entries[i].Name)
		}
	}

	// Verify table escaping for pipe and newline characters.
	custom := RenderToolsMarkdown([]map[string]any{
		{
			"name":        "demo_tool",
			"description": "Line one\nLine two | extra",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"mode": map[string]any{
						"type":        []string{"string", "null"},
						"description": "A | B\nchoice",
					},
				},
				"required": []string{"mode"},
			},
		},
	})
	if !strings.Contains(custom, `A \| B choice`) {
		t.Fatalf("expected escaped table cell in markdown:\n%s", custom)
	}
	if !strings.Contains(custom, "`string \\| null`") {
		t.Fatalf("expected union type in markdown:\n%s", custom)
	}
}

func TestToolSummary(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"第一句。第二句。", "第一句。"},
		{"First sentence. Second sentence.", "First sentence."},
		{"Line one\nLine two", "Line one"},
		{"  trimmed  ", "trimmed"},
		{"", ""},
	}
	for _, tc := range cases {
		if got := ToolSummary(tc.in); got != tc.want {
			t.Errorf("ToolSummary(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
