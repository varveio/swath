// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// This process is dedicated to one invocation of the embedded command.
package host_test

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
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

// Run the host entry point in a child so Exit can terminate the process.
func Example_exit() {
	if args := flag.Args(); len(args) > 0 && args[0] == "example-host" {
		os.Args = args
		command.Exit(command.Main(context.Background(), "example-host", os.Args[1:], os.Stdout, os.Stderr))
		return
	}

	child := exec.Command(os.Args[0], "-test.run=^Example_exit$", "--", "example-host", "list", "--bogus")
	var stderr bytes.Buffer
	child.Stderr = &stderr
	if err := child.Run(); err != nil && child.ProcessState == nil {
		panic(err)
	}
	fmt.Printf("stderr %q\nexit %d\n", stderr.String(), child.ProcessState.ExitCode())
	// Output:
	// stderr "swath: unknown flag --bogus\nSee 'swath list --help'.\n"
	// exit 2
}
