// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package examples

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/docs/internal/manual"
	"github.com/varveio/swath/internal/replay/server"
	"github.com/varveio/swath/internal/replay/store"
	"github.com/varveio/swath/internal/replay/store/memstore"
	"github.com/varveio/swath/internal/shapes/shaperun"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// sourceFence reads the complete command between a page fixture's producer markers.
func sourceFence(t *testing.T, page, marker string) manual.Fence {
	t.Helper()
	body := strings.ReplaceAll(read(t, docs.Path(t, page+".md")), "\r\n", "\n")
	lines := strings.Split(body, "\n")
	_, fences, err := manual.Markdown(body)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fences {
		if generatedMarker(lines, f) == marker {
			return f
		}
	}
	t.Fatalf("%s: missing %s", page, marker)
	return manual.Fence{}
}

const sourceIsolation = `export HTTP_PROXY=http://127.0.0.1:1 HTTPS_PROXY=http://127.0.0.1:1 NO_PROXY=127.0.0.1,localhost
`

func TestDocsSourcePrefixes(t *testing.T) {
	bin := binary(t, filepath.Dir(docs.Path(t, ".")))
	for _, tc := range []struct{ page, protocol, bucket, account, prefix string }{
		{"s3", "s3", "noaa-gestofs-pds", "", "stofs_2d_glo.20230113/"},
		{"gcs", "gcs", "gcp-public-data-landsat", "", "LC08/01/001/"},
		{"azure", "azure", "citydatacontainer", "azureopendatastorage", "Crime/"},
	} {
		t.Run(tc.page, func(t *testing.T) {
			want := []string{tc.prefix + "a", tc.prefix + "sub/b"}
			// The adjacent prefix distinguishes a directory-style prefix from a string prefix.
			var objects []store.Object
			modified := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			for _, key := range []string{want[0], want[1], strings.TrimSuffix(tc.prefix, "/") + "-old/c"} {
				size := int64(3)
				objects = append(objects, store.Object{Key: []byte(key), Size: &size, LastModified: &modified})
			}
			st, err := memstore.New(objects, memstore.Options{Rollup: true})
			if err != nil {
				t.Fatal(err)
			}
			s, err := server.New(server.Config{
				Host: "127.0.0.1", MetricsPort: -1, SlowRequestLog: -1,
				Bucket: tc.bucket, AzureAccount: tc.account, Protocols: []string{tc.protocol},
				Store: st, ServingMode: "SORTED",
				MaxConcurrentRequests: server.DefaultMaxConcurrentRequests,
				MaxResponseBytes:      server.DefaultMaxResponseBytes,
				ResponseBufferBudget:  server.DefaultResponseBufferBudget,
				StopTimeout:           server.DefaultStopTimeout,
				IdleTimeout:           server.DefaultIdleTimeout,
				WriteTimeout:          server.DefaultWriteTimeout,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Listen(); err != nil {
				t.Fatal(err)
			}
			go s.Serve()
			t.Cleanup(func() { s.Shutdown(time.Second) })
			url := fmt.Sprintf("http://127.0.0.1:%d", s.Port())
			if tc.protocol == "gcs" {
				url += "/storage/v1/"
			}

			route := func(marker string) manual.Fence {
				f := sourceFence(t, "sources/"+tc.page, tc.page+marker)
				// Only transport routing differs from the public invocation. Keep all source operands.
				f.Body = sourceIsolation + strings.TrimSuffix(f.Body, "\n") + " --endpoint-url " + url + "\n"
				return f
			}
			f := route("-prefix")
			dir := newFixture(t, "empty")
			ex := savedPrefixCase()
			if tc.page == "gcs" {
				f.Body = "export GOOGLE_APPLICATION_CREDENTIALS=missing.json\n" + f.Body
				warning := sourceFence(t, "reference/store-connections", "gcs-anonymous-warning")
				ex.Stderr = warning.Body + ex.Stderr
			}
			execute(t, bin, dir, f, ex, map[string]string{})
			checkSourceKeys(t, dir, want)
			totals := totalRow(tc.prefix) + "prefix\t1\t1\t3\t0\t\\N\t1\t2026-01-02T03:04:05.000000Z\tsize\tname\tfalse\t" + tc.prefix + "sub/\n"
			execute(t, bin, newFixture(t, "empty"), route("-totals"), exampleCase{ID: "totals", Stdout: totals}, map[string]string{})
		})
	}
}

func totalRow(prefix string) string {
	const header = "row_type\tdepth\tobjects\tsize\tsize_missing\tallocated_bytes\tallocated_bytes_missing\tmax_last_modified\tprimary\tsort\tlinks_once\tprefix\n"
	return header + "total\t0\t2\t6\t0\t\\N\t2\t2026-01-02T03:04:05.000000Z\tsize\tname\tfalse\t" + prefix + "\n"
}

func savedPrefixCase() exampleCase {
	return exampleCase{
		ID:       "save-prefix",
		Stderr:   "  complete: 2 objects, 6 B in 0.0s → inventory (1 part, 3.67 KiB)\n  next: swath show inventory · swath du --from-dataset inventory\n",
		Bindings: []binding{{"listing", "elapsed", "0.0s"}, {"part", "size", "3.67 KiB"}},
		Exists:   "inventory/manifest.json",
	}
}

func checkSourceKeys(t *testing.T, dir string, want []string) {
	t.Helper()
	got, err := shaperun.DatasetKeys(filepath.Join(dir, "inventory"))
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("saved keys %q, want %q: %v", got, want, err)
	}
}

func TestDocsS3EndpointComparison(t *testing.T) {
	bin := binary(t, filepath.Dir(docs.Path(t, ".")))
	when := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	backend := s3test.Backend(t, nil, s3mem.WithTimeSource(gofakes3.FixedTimeSource(when)))
	for _, key := range []string{"logs/a", "logs/b", "logs-old/c"} {
		if _, err := backend.PutObject(s3test.Name, key, nil, strings.NewReader("abc"), 3, nil); err != nil {
			t.Fatal(err)
		}
	}
	current := s3test.Serve(t, s3test.Handler(backend))
	for _, marker := range []string{"endpoint-prefix", "compare-count", "compare-versions"} {
		// The AWS CLI and Bash comparison recipes run on the Linux docs runner.
		if marker != "endpoint-prefix" && runtime.GOOS != "linux" {
			continue
		}
		t.Run(marker, func(t *testing.T) {
			if marker != "endpoint-prefix" {
				if _, err := exec.LookPath("aws"); err != nil {
					if os.Getenv("SWATH_REQUIRE_DOC_EXAMPLES") == "1" {
						t.Fatal("the docs tier requires the AWS CLI for this comparison")
					}
					t.Skip("the comparison needs the AWS CLI; the docs tier requires it")
				}
			}
			url := current
			if marker == "compare-versions" {
				url = deletedFolderEndpoint(t)
			}
			f := sourceFence(t, "sources/s3-endpoints", marker)
			f.Body = sourceIsolation + "export ENDPOINT=" + url + " REGION=us-east-1 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_PAGER=''\n" + f.Body
			dir := newFixture(t, "empty")
			ex := exampleCase{ID: marker}
			switch marker {
			case "endpoint-prefix":
				ex = savedPrefixCase()
			case "compare-count":
				ex.Stdout = totalRow("logs/") + "Total Objects: 2\n   Total Size: 6\n"
			}
			execute(t, bin, dir, f, ex, map[string]string{})
			if marker == "endpoint-prefix" {
				checkSourceKeys(t, dir, []string{"logs/a", "logs/b"})
			}
			if marker == "compare-versions" {
				versions := "logs/\tC7gMeKDfXWyWgbBOsyECUo34zL7Joi3I\tfalse\nlogs/\tP.iNvxsEbRxZbWLJjKwyyxFLOIvt5RKj\ttrue\n"
				for _, file := range []string{"swath.tsv", "aws.tsv"} {
					data, err := os.ReadFile(filepath.Join(dir, file))
					if err != nil || string(data) != versions {
						t.Fatalf("%s: %q, want full fixture history %q: %v", file, data, versions, err)
					}
				}
			}
		})
	}
}

func deletedFolderEndpoint(t *testing.T) string {
	t.Helper()
	// Replay the captured history of a deleted folder object under the example prefix.
	root := filepath.Dir(docs.Path(t, "."))
	capture := read(t, filepath.Join(root, "internal/source/s3/client/testdata/versions/deleted-folder.xml"))
	history := strings.NewReplacer("ai/", "logs/", "covid19-lake", s3test.Name).Replace(capture)
	return s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if !q.Has("versions") || strings.TrimSuffix(r.URL.Path, "/") != "/"+s3test.Name {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		if strings.HasPrefix("logs/", q.Get("prefix")) && q.Get("key-marker") < "logs/" {
			fmt.Fprint(w, history)
		} else {
			fmt.Fprint(w, "<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated></ListVersionsResult>")
		}
	}))
}
