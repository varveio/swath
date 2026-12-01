// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/gcs"
)

// TestGCSEmulatorRemote exercises remote.Open and remote.OpenDestination
// through STORAGE_EMULATOR_HOST against an independent GCS emulator when
// SWATH_GCS_EMULATOR is set.
func TestGCSEmulatorRemote(t *testing.T) {
	ep := strings.TrimSpace(os.Getenv("SWATH_GCS_EMULATOR"))
	if ep == "" {
		t.Skip("SWATH_GCS_EMULATOR not set")
	}
	ep = strings.TrimSuffix(ep, "/")
	if !strings.Contains(ep, "://") {
		ep = "http://" + ep
	}

	setupCtx, cancelSetup := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelSetup()

	bkt := fmt.Sprintf("swath-remote-emu-%d", time.Now().UnixNano())
	createBody, _ := json.Marshal(map[string]string{"name": bkt})
	req, err := http.NewRequestWithContext(setupCtx, http.MethodPost, ep+"/storage/v1/b?project=test", bytes.NewReader(createBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("create emulator bucket: %v", err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK && res.StatusCode != http.StatusCreated {
		t.Fatalf("create emulator bucket status = %d", res.StatusCode)
	}

	t.Setenv("STORAGE_EMULATOR_HOST", ep)
	ctx := context.Background()

	dst, err := OpenDestination(ctx, "gs://"+bkt+"/ds", Options{
		GCSWrite: gcs.WriteOptions{ChunkSize: 256 << 10},
	})
	if err != nil {
		t.Fatalf("OpenDestination: %v", err)
	}
	defer dst.Close()

	// Multi-chunk resumable write + CreateOnly conflict via OpenDestination.
	payload := bytes.Repeat([]byte("swath-gcs-emu-01"), 20000) // 320 KiB > 256 KiB chunk
	rc, err := dst.Writer().PutIfAbsent(ctx, "parts/p0.bin", payload)
	if err != nil {
		t.Fatalf("PutIfAbsent: %v", err)
	}
	if _, err := dst.Writer().PutIfAbsent(ctx, "parts/p0.bin", []byte("dup")); !errors.Is(err, objfile.ErrExists) {
		t.Fatalf("duplicate PutIfAbsent = %v, want ErrExists", err)
	}

	// Read back through remote.Open (STORAGE_EMULATOR_HOST auto-detected).
	st, err := Open(ctx, "gs://"+bkt+"/ds")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	whole, id, err := st.ReadObject(ctx, "parts/p0.bin", int64(len(payload))+1024)
	if err != nil || !bytes.Equal(whole, payload) || id != rc.Identity {
		t.Fatalf("ReadObject: len=%d id=%q err=%v", len(whole), id, err)
	}
	f, err := st.Open(ctx, "parts/p0.bin")
	if err != nil {
		t.Fatalf("Store.Open: %v", err)
	}
	defer f.Close()
	buf := make([]byte, 128)
	if _, err := f.WithContext(ctx).ReadAt(buf, 1024); err != nil || !bytes.Equal(buf, payload[1024:1152]) {
		t.Fatalf("ReadAt: err=%v mismatch=%v", err, !bytes.Equal(buf, payload[1024:1152]))
	}
	if err := dst.Writer().DeleteIf(ctx, "parts/p0.bin", rc.Identity); err != nil {
		t.Fatalf("DeleteIf: %v", err)
	}
}
