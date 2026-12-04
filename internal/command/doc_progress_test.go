// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestDocsProgressExample(t *testing.T) {
	const page = "reference/progress.md"
	args := strings.Fields("list media -q -o media-inventory")
	if stdout := runMediaExample(t, args); stdout != "" {
		t.Fatalf("quiet dataset listing wrote %q to stdout", stdout)
	}
	const filter = "{object_bytes, parts_written, rows_fetched, rows_retained, state}"
	const progressFile = "media-inventory/.swath/progress.json"
	docBlock(t, page, "example-command", "sh", "swath "+strings.Join(args, " ")+"\njq -S '"+filter+"' "+progressFile+"\n")

	b, err := os.ReadFile(progressFile)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil {
		t.Fatal(err)
	}
	// Project only the documented members. Missing fields, including
	// a missing zero count, must fail independently of UPDATE.
	want := map[string]string{
		"state": `"done"`, "rows_fetched": "2", "rows_retained": "0",
		"object_bytes": "4", "parts_written": "1",
	}
	sample := make(map[string]json.RawMessage, len(want))
	for key, expected := range want {
		if actual := string(fields[key]); actual != expected {
			t.Fatalf("progress.%s = %q, want %q", key, actual, expected)
		}
		sample[key] = fields[key]
	}
	excerpt, err := json.MarshalIndent(sample, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	out, err := exec.CommandContext(t.Context(), "jq", "-S", filter, progressFile).Output()
	if err != nil {
		t.Fatalf("jq: %v", err)
	}
	projected := strings.ReplaceAll(string(out), "\r\n", "\n")
	if want := string(excerpt) + "\n"; projected != want {
		t.Fatalf("jq printed %q, want %q", projected, want)
	}
	docBlock(t, page, "example-sample", "json", projected)
}
