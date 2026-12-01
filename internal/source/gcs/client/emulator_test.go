// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// TestGCSEmulatorList exercises internal/source/gcs/client (objects.list,
// objects.get, buckets.get) against an independent third-party GCS emulator
// when SWATH_GCS_EMULATOR is set (e.g. "http://127.0.0.1:4443").
func TestGCSEmulatorList(t *testing.T) {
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

	bkt := fmt.Sprintf("swath-list-emu-%d", time.Now().UnixNano())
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

	keys := []string{"a/1.txt", "a/2+space .txt", "b/sub/3.txt"}
	for _, k := range keys {
		u := ep + "/upload/storage/v1/b/" + bkt + "/o?uploadType=media&name=" + escapeSegment(k)
		ureq, err := http.NewRequestWithContext(setupCtx, http.MethodPost, u, strings.NewReader("body-"+k))
		if err != nil {
			t.Fatal(err)
		}
		ures, err := http.DefaultClient.Do(ureq)
		if err != nil {
			t.Fatalf("seed %s: %v", k, err)
		}
		ures.Body.Close()
		if ures.StatusCode != http.StatusOK && ures.StatusCode != http.StatusCreated {
			t.Fatalf("seed %s status = %d", k, ures.StatusCode)
		}
	}

	c, err := New(context.Background(), Config{
		Endpoint:  ep + "/storage/v1/",
		Anonymous: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseIdleConnections()

	ctx := context.Background()
	if err := c.Bucket(ctx, bkt); err != nil {
		t.Fatalf("Bucket: %v", err)
	}

	// Paginated list with MaxResults=2.
	var got []string
	var tok string
	for {
		p, err := c.List(ctx, &ListInput{Bucket: bkt, MaxResults: 2, PageToken: tok})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		for _, it := range p.Items {
			got = append(got, it.Name)
		}
		if p.NextPageToken == "" {
			break
		}
		tok = p.NextPageToken
	}
	if len(got) != len(keys) {
		t.Fatalf("listed %v, want %v", got, keys)
	}
	for i := range keys {
		if got[i] != keys[i] {
			t.Fatalf("listed[%d] = %q, want %q", i, got[i], keys[i])
		}
	}

	// Delimited list.
	dp, err := c.List(ctx, &ListInput{Bucket: bkt, Delimiter: "/"})
	if err != nil {
		t.Fatalf("List(delimiter=/): %v", err)
	}
	if len(dp.Prefixes) != 2 || dp.Prefixes[0] != "a/" || dp.Prefixes[1] != "b/" {
		t.Fatalf("prefixes = %v, want [a/ b/]", dp.Prefixes)
	}

	// Direct objects.get on key with slash, plus, and space.
	obj, err := c.Get(ctx, bkt, "a/2+space .txt")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if obj.Name != "a/2+space .txt" || obj.Size != int64(len("body-a/2+space .txt")) || obj.Generation <= 0 {
		t.Fatalf("Get returned %+v", obj)
	}
}
