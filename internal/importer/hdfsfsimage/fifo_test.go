// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package hdfsfsimage

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// TestNamedPipeRefused: a named pipe as the image or its VERSION file is
// refused unopened, where an open would wait for a writer. The pipe has one
// here, waiting for a reader, so that an import that opens it fails the
// test and does not hang it.
func TestNamedPipeRefused(t *testing.T) {
	for name, opt := range map[string]func(pipe string) Options{
		"IMAGE":               func(p string) Options { return Options{Image: p} },
		"--hdfs-version-file": func(p string) Options { return Options{Image: hadoopImage, VersionFile: p} },
	} {
		t.Run(name, func(t *testing.T) {
			pipe := filepath.Join(t.TempDir(), "pipe")
			if err := syscall.Mkfifo(pipe, 0o600); err != nil {
				t.Skip(err)
			}
			wrote := make(chan error, 1)
			go func() {
				w, err := os.OpenFile(pipe, os.O_WRONLY, 0)
				if err == nil {
					err = w.Close()
				}
				wrote <- err
			}()
			_, err := loadFile(opt(pipe), frameBytes)
			r, rerr := os.OpenFile(pipe, os.O_RDONLY|syscall.O_NONBLOCK, 0) // lets the writer go
			if rerr != nil {
				t.Fatal(rerr)
			}
			defer r.Close()
			if werr := <-wrote; werr != nil {
				t.Fatal(werr)
			}
			if err == nil || !strings.Contains(err.Error(), name+" "+pipe+" is not a regular file") {
				t.Fatalf("%v, want the pipe refused", err)
			}
		})
	}
}
