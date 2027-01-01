package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/arcadia/amg/internal/api"
)

func runTools(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(`Usage:
  amg tools list [--json]
  amg tools describe <name> [--json]
  amg tools docgen [--write PATH] [--check PATH]`)
		return nil
	}

	switch args[0] {
	case "list":
		return runToolsList(args[1:])
	case "describe":
		return runToolsDescribe(args[1:])
	case "docgen":
		return runToolsDocgen(args[1:])
	default:
		return fmt.Errorf("unknown tools subcommand %q (expected list, describe, or docgen)", args[0])
	}
}

func runToolsList(args []string) error {
	fs := flag.NewFlagSet("tools list", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	asJSON := fs.Bool("json", false, "Output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("tools list accepts no positional arguments")
	}

	entries := api.ToolEntriesFromDefinitions(api.BuiltinToolDefinitions())
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(entries)
	}
	width := 0
	for _, entry := range entries {
		if len(entry.Name) > width {
			width = len(entry.Name)
		}
	}
	for _, entry := range entries {
		fmt.Printf("%-*s  %s\n", width, entry.Name, entry.Summary)
	}
	return nil
}

func runToolsDescribe(args []string) error {
	fs := flag.NewFlagSet("tools describe", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	asJSON := fs.Bool("json", false, "Output full JSON schema entry")
	var pos []string
	var flagArgs []string
	for _, arg := range args {
		if strings.HasPrefix(arg, "-") {
			flagArgs = append(flagArgs, arg)
		} else {
			pos = append(pos, arg)
		}
	}
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("tools describe requires exactly one tool name")
	}
	target := pos[0]
	entries := api.ToolEntriesFromDefinitions(api.BuiltinToolDefinitions())
	for _, entry := range entries {
		if entry.Name != target {
			continue
		}
		if *asJSON {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(entry)
		}
		fmt.Print(api.RenderToolDescribeMarkdown(entry))
		return nil
	}
	return fmt.Errorf("unknown tool %q (run `amg tools list` to inspect available tools)", target)
}

func runToolsDocgen(args []string) error {
	fs := flag.NewFlagSet("tools docgen", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	writePath := fs.String("write", "", "Write generated Markdown reference to PATH")
	checkPath := fs.String("check", "", "Verify PATH matches generated Markdown reference")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("tools docgen accepts no positional arguments")
	}
	if *writePath != "" && *checkPath != "" {
		return errors.New("tools docgen accepts either --write or --check, not both")
	}

	rendered := api.RenderToolsMarkdown(api.BuiltinToolDefinitions())
	if *writePath != "" {
		if err := os.MkdirAll(filepath.Dir(*writePath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(*writePath, []byte(rendered), 0o644); err != nil {
			return err
		}
		return nil
	}
	if *checkPath != "" {
		existing, err := os.ReadFile(*checkPath)
		if err != nil {
			return fmt.Errorf("tool docs check failed for %s: %w (run `amg tools docgen --write %s`)", *checkPath, err, *checkPath)
		}
		if string(existing) != rendered {
			return fmt.Errorf("tool docs drift detected in %s:\n%s\nRun `amg tools docgen --write %s` to regenerate.", *checkPath, summarizeLineDiff(string(existing), rendered), *checkPath)
		}
		return nil
	}
	_, err := os.Stdout.WriteString(rendered)
	return err
}

func summarizeLineDiff(have, want string) string {
	haveLines := strings.Split(strings.TrimSuffix(have, "\n"), "\n")
	wantLines := strings.Split(strings.TrimSuffix(want, "\n"), "\n")
	maxLines := len(haveLines)
	if len(wantLines) > maxLines {
		maxLines = len(wantLines)
	}
	var diffs []string
	shown := 0
	total := 0
	for i := 0; i < maxLines; i++ {
		var h, w string
		hasH := i < len(haveLines)
		hasW := i < len(wantLines)
		if hasH {
			h = haveLines[i]
		}
		if hasW {
			w = wantLines[i]
		}
		if hasH == hasW && h == w {
			continue
		}
		total++
		if shown < 10 {
			shown++
			if hasH {
				diffs = append(diffs, fmt.Sprintf("  line %d (-): %s", i+1, h))
			}
			if hasW {
				diffs = append(diffs, fmt.Sprintf("  line %d (+): %s", i+1, w))
			}
		}
	}
	if total > shown {
		diffs = append(diffs, fmt.Sprintf("  ... and %d more differing line(s) (have %d lines, want %d lines)", total-shown, len(haveLines), len(wantLines)))
	}
	return strings.Join(diffs, "\n")
}
