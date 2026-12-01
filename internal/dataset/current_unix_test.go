// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package dataset

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// TestCurrentAndLockRefuseFIFO: a FIFO at CURRENT or .swath/lock is refused
// immediately without blocking for a writer.
func TestCurrentAndLockRefuseFIFO(t *testing.T) {
	dir := t.TempDir()
	curFIFO := filepath.Join(dir, CurrentName)
	if err := syscall.Mkfifo(curFIFO, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, Workspace), 0o755); err != nil {
		t.Fatal(err)
	}
	lockFIFO := filepath.Join(dir, Workspace, LockName)
	if err := syscall.Mkfifo(lockFIFO, 0o600); err != nil {
		t.Fatal(err)
	}

	d, err := OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	checkNoBlock := func(name string, fifo string, fn func() error, verify func(error)) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- fn() }()
		select {
		case err := <-done:
			verify(err)
		case <-time.After(5 * time.Second):
			if f, err := os.OpenFile(fifo, os.O_WRONLY, 0); err == nil {
				f.Close()
			}
			t.Fatalf("%s blocked on FIFO", name)
		}
	}

	checkNoBlock("ReadCurrent", curFIFO, func() error {
		_, exists, err := d.ReadCurrent()
		if !exists {
			return errors.New("expected exists=true")
		}
		return err
	}, func(err error) {
		if !errors.Is(err, ErrUnsafeLayout) {
			t.Fatalf("ReadCurrent(FIFO) = %v, want ErrUnsafeLayout", err)
		}
	})

	checkNoBlock("Source.Open(CURRENT)", curFIFO, func() error {
		f, err := d.Source().Open(context.Background(), CurrentName)
		if f != nil {
			f.Close()
		}
		return err
	}, func(err error) {
		if err == nil || errors.Is(err, fs.ErrNotExist) || !errors.Is(err, ErrUnsafeLayout) {
			t.Fatalf("Source().Open(CURRENT FIFO) = %v, want ErrUnsafeLayout without fs.ErrNotExist", err)
		}
	})

	checkNoBlock("Dir.Lock", lockFIFO, func() error {
		lk, err := d.Lock(context.Background())
		if lk != nil {
			_ = lk.Release()
		}
		return err
	}, func(err error) {
		if !errors.Is(err, ErrUnsafeLayout) {
			t.Fatalf("Lock(FIFO) = %v, want ErrUnsafeLayout", err)
		}
	})
}
