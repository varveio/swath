// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
)

func TestLockFileConcurrentCreate(t *testing.T) {
	const (
		rounds  = 512
		workers = 32
	)

	parent := t.TempDir()
	for round := range rounds {
		dir := filepath.Join(parent, fmt.Sprint(round))
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		ws, err := d.Sub(Workspace, true)
		if err != nil {
			_ = d.Close()
			t.Fatal(err)
		}

		// Race the first create-open in a fresh workspace without the flock backoff.
		start := make(chan struct{})
		var ready, done sync.WaitGroup
		var errs [workers]error
		ready.Add(workers)
		for i := range workers {
			done.Go(func() {
				ready.Done()
				<-start
				f, _, err := openLockFile(ws)
				if err == nil {
					err = f.Close()
				}
				errs[i] = err
			})
		}
		ready.Wait()
		close(start)
		done.Wait()
		if err := errors.Join(ws.Close(), d.Close()); err != nil {
			t.Fatal(err)
		}

		for worker, err := range errs {
			if err != nil {
				var errno syscall.Errno
				hasErrno := errors.As(err, &errno)
				t.Fatalf("round %d worker %d: %v (not exist=%t, has errno=%t, errno=%d)",
					round, worker, err, errors.Is(err, fs.ErrNotExist), hasErrno, errno)
			}
		}
	}
}
