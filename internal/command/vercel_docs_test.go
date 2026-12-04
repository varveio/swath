// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/internal/shapes"
	"github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
)

// The provider page saves only the named prefix, including real marker blobs.
func TestDocsVercelListing(t *testing.T) {
	page, err := os.ReadFile(docs.Path(t, "sources/vercel.md"))
	if err != nil {
		t.Fatal(err)
	}
	const example = "swath list vercel://" + verceltest.Store + "/uploads/ -o inventory"
	if !strings.Contains(string(page), "\n```sh\n"+example+"\n```\n") {
		t.Fatalf("provider page is missing the tested command %q", example)
	}

	t.Chdir(t.TempDir())
	t.Setenv(vercel.TokenEnv, verceltest.Token)
	blob := verceltest.Blob{Size: 3, UploadedAt: time.Unix(1, 0).UTC(), ETag: "file"}
	marker := verceltest.Blob{UploadedAt: blob.UploadedAt, ETag: "marker"}
	fake := verceltest.New(map[string]verceltest.Blob{
		"uploads/": marker, "uploads/images/a": blob, "uploads-old/b": blob,
	})
	vercel.CommandHTTPClient = fake.Client()
	t.Cleanup(func() { vercel.CommandHTTPClient = nil })
	stderr := captureSyncStderr(t)
	args := strings.Fields(example)[1:]
	if code := conclude(dispatch(t.Context(), args, io.Discard)); code != 0 {
		t.Fatalf("example exited %d: %s", code, stderr)
	}
	line, _, _ := strings.Cut(strings.TrimSpace(stderr.String()), "\n")
	if !strings.HasPrefix(line, "complete: 2 objects, 3 B in ") {
		t.Fatalf("unexpected closing line %q", line)
	}
	keys, err := shapes.DatasetKeys("inventory")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"uploads/", "uploads/images/a"}; !slices.Equal(keys, want) {
		t.Fatalf("saved keys %q, want %q", keys, want)
	}
}
