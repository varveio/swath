// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// This process is dedicated to one invocation of the embedded command.
package host_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/varveio/swath/command"
)

func Example() {
	dir, err := os.MkdirTemp("", "media")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("demo"), 0600); err != nil {
		panic(err)
	}

	args := []string{"list", dir, "--format", "tsv", "--columns", "key", "--no-header", "-q"}
	var stdout, stderr bytes.Buffer
	code := command.Main(context.Background(), "media-host", args, &stdout, &stderr)
	fmt.Printf("stdout %q\nstderr %q\nexit %d\n", stdout.String(), stderr.String(), code)
	// Output:
	// stdout "notes.txt\n"
	// stderr ""
	// exit 0
}
