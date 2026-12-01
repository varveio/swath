// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/gcs"
	"github.com/varveio/swath/objfile/internal/objfiletest"
)

// TestGCSEmulator exercises objfile/gcs against an independent third-party GCS
// emulator (such as fsouza/fake-gcs-server) when SWATH_GCS_EMULATOR is set to
// its base URL (e.g. "http://127.0.0.1:4443").
func TestGCSEmulator(t *testing.T) {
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

	bkt := fmt.Sprintf("swath-emu-%d", time.Now().UnixNano())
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

	cl, err := gcs.NewClient(gcs.ClientOptions{
		Endpoint:    ep + "/storage/v1/",
		MaxAttempts: gcs.DefaultMaxAttempts,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	op := gcs.New(cl, bkt)
	w := gcs.NewWriter(cl, bkt, gcs.WriteOptions{ChunkSize: chunk})
	ctx := context.Background()

	// Missing object maps to fs.ErrNotExist.
	if _, err := op.Open(ctx, "does-not-exist"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open(missing) = %v, want fs.ErrNotExist", err)
	}

	// Upload 0-byte, small multipart, exact chunk, and multi-chunk resumable objects.
	cases := []struct {
		name string
		size int
	}{
		{"empty.bin", 0},
		{"dir/small a+b.bin", 1234},
		{"dir/exact-chunk.bin", chunk},
		{"dir/multi/resumable.bin", 3*chunk + 77},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := objfiletest.Data(tc.size, byte(i+1))
			rc, err := upload(t, w, tc.name, data)
			if err != nil {
				t.Fatalf("upload %s (%d bytes): %v", tc.name, tc.size, err)
			}
			if rc.Size != int64(tc.size) || rc.Identity == "" {
				t.Fatalf("unexpected receipt %+v", rc)
			}

			// CreateOnly conflict must fail with ErrExists and keep original bytes.
			if _, err := w.PutIfAbsent(ctx, tc.name, []byte("overwrite")); !errors.Is(err, objfile.ErrExists) {
				t.Fatalf("PutIfAbsent over existing = %v, want ErrExists", err)
			}

			// Whole-object ReadObject (including X-Goog-Hash CRC32C when returned).
			whole, id, err := objfile.ReadObject(ctx, op, tc.name, int64(tc.size)+1024)
			if err != nil || !bytes.Equal(whole, data) || id != rc.Identity {
				t.Fatalf("ReadObject = %d bytes, id=%q, err=%v (want %d bytes, id=%q)", len(whole), id, err, tc.size, rc.Identity)
			}

			// Open + OpenSized + ranged reads.
			obj, err := op.Open(ctx, tc.name)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if obj.Size() != int64(tc.size) || obj.Identity() != rc.Identity {
				t.Fatalf("Open size=%d id=%q, want %d %q", obj.Size(), obj.Identity(), tc.size, rc.Identity)
			}
			if tc.size >= 100 {
				buf := make([]byte, 64)
				if _, err := obj.WithContext(ctx).ReadAt(buf, 17); err != nil || !bytes.Equal(buf, data[17:81]) {
					t.Fatalf("ReadAt: err=%v mismatch=%v", err, !bytes.Equal(buf, data[17:81]))
				}
				sized, err := op.OpenSized(ctx, tc.name, int64(tc.size))
				if err != nil {
					t.Fatalf("OpenSized: %v", err)
				}
				ranges := []objfile.Range{
					{Off: 0, Buf: make([]byte, 32)},
					{Off: int64(tc.size - 32), Buf: make([]byte, 32)},
				}
				if err := objfile.ReadRanges(ctx, sized, ranges); err != nil {
					t.Fatalf("ReadRanges: %v", err)
				}
				if !bytes.Equal(ranges[0].Buf, data[:32]) || !bytes.Equal(ranges[1].Buf, data[tc.size-32:]) {
					t.Fatal("ReadRanges returned wrong bytes")
				}
				_ = sized.Close()
			}
			_ = obj.Close()

			// DeleteIf wrong generation -> ErrObjectChanged; matching generation -> nil; second -> fs.ErrNotExist.
			gen, _ := strconv.ParseInt(rc.Identity, 10, 64)
			if err := w.DeleteIf(ctx, tc.name, strconv.FormatInt(gen+999, 10)); !errors.Is(err, objfile.ErrObjectChanged) {
				t.Fatalf("DeleteIf wrong gen = %v, want ErrObjectChanged", err)
			}
			if err := w.DeleteIf(ctx, tc.name, rc.Identity); err != nil {
				t.Fatalf("DeleteIf: %v", err)
			}
			if err := w.DeleteIf(ctx, tc.name, rc.Identity); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("DeleteIf after delete = %v, want fs.ErrNotExist", err)
			}
		})
	}
}
