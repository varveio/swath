// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package examples

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/docs/internal/manual"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/shapes/shaperun"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/objfile/s3/s3fake"
	store "github.com/varveio/swath/source"
)

// TestDocsBucketPages owns the bounded blocks in these pages' generated
// lists. Run their displayed shell in the ordinary example runner with
// isolated source and destination endpoints. Check the saved rows too.
func TestDocsBucketPages(t *testing.T) {
	bin := binary(t, filepath.Dir(docs.Path(t, ".")))
	for _, page := range []string{"running", "size-a-run", "guide/tune-a-run", "resume-and-refresh", "guide/repeat-a-listing", "all-versions", "production", "guide/write-to-a-bucket", "reference/cut-file"} {
		t.Run(page, func(t *testing.T) {
			s3test.NoCredentials(t)
			dir := newFixture(t, "empty")
			keys := []string{"logs/a", "logs/b"}
			interrupted := page == "resume-and-refresh" || page == "guide/tune-a-run"
			if interrupted {
				keys = append(keys, "logs/c", "logs/d")
			}
			initial := slices.Clone(keys)
			if page == "guide/repeat-a-listing" {
				initial[1] = "logs/old"
			}
			source := s3test.Backend(t, append(initial, "logs-old/c"))
			handler := s3test.Handler(source)
			if page == "all-versions" {
				handler = deletedFolderPages(t)
			}
			endpoint := s3test.Serve(t, handler)
			remote := s3fake.New("out")
			state := "export AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=fixture AWS_SECRET_ACCESS_KEY=fixture\n" +
				"export AWS_ENDPOINT_URL_S3=" + endpoint + "\n"
			var outputURL string
			if page == "guide/write-to-a-bucket" {
				outputURL = s3test.Serve(t, remote)
				state += "export OUTPUT_ENDPOINT=" + outputURL + "\n"
			}
			if interrupted {
				state += "unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY\n"
			}
			if err := os.WriteFile(filepath.Join(filepath.Dir(dir), "tmp", "bash-state"), []byte(state), 0600); err != nil {
				t.Fatal(err)
			}

			// The prior and crash fixtures are built by the same listing entry
			// point as the CLI, with a fault on the third durable part record.
			list := command.ListOptions{Source: "s3://bkt/logs/", Connection: &store.Options{
				Endpoint: endpoint, Anonymous: true, S3: store.S3Options{Region: "us-east-1", PathStyle: true}}, Output: filepath.Join(dir, "inventory")}
			if interrupted {
				if page == "guide/tune-a-run" {
					list.Output = filepath.Join(dir, "DIR")
					list.SpillBudget = 2 << 20
					stats := false
					list.Stats = &stats
				}
				interruptAfterThreeParts(t, dir, list)
			}
			if page == "guide/repeat-a-listing" || page == "reference/cut-file" {
				if _, err := command.List(t.Context(), list); err != nil {
					t.Fatal(err)
				}
			}

			if page == "guide/repeat-a-listing" {
				if _, err := source.DeleteObject(s3test.Name, "logs/old"); err != nil {
					t.Fatal(err)
				}
				const key = "logs/b"
				if _, err := source.PutObject(s3test.Name, key, nil, strings.NewReader(key), int64(len(key)), nil); err != nil {
					t.Fatal(err)
				}
			}

			runBucketExamples(t, bin, dir, page, outputURL)
			out := "inventory"
			switch page {
			case "guide/tune-a-run":
				out = "DIR"
				compareResumedParts(t, filepath.Join(dir, "uninterrupted"), filepath.Join(dir, out))
			case "size-a-run":
				out = "sample"
				checkPilotFigures(t, dir)
			case "guide/repeat-a-listing":
				out = "inventory-2"
				replaced, err := shaperun.DatasetKeys(filepath.Join(dir, "inventory"))
				if err != nil || !slices.Equal(replaced, keys) {
					t.Fatalf("replaced keys %q, want %q: %v", replaced, keys, err)
				}
			case "all-versions":
				current, err := shaperun.DatasetKeys(filepath.Join(dir, "current"))
				if err != nil || len(current) != 0 {
					t.Fatalf("current keys %q, want none: %v", current, err)
				}
				out, keys = "history", []string{"ai/", "ai/"}
			case "production":
				out = "inventory-2026-11-08"
			case "guide/write-to-a-bucket":
				out = "download"
				copyPublishedListing(t, remote, "nightly/2026-11-08/", filepath.Join(dir, out))
			case "resume-and-refresh":
				compareResumedParts(t, filepath.Join(dir, "uninterrupted"), filepath.Join(dir, out))
			}
			got, err := shaperun.DatasetKeys(filepath.Join(dir, out))
			if err != nil || !slices.Equal(got, keys) {
				t.Fatalf("saved keys %q, want %q: %v", got, keys, err)
			}
		})
	}
}

func interruptAfterThreeParts(t *testing.T, dir string, list command.ListOptions) {
	t.Helper()
	list.PartMaxRows, list.Encoders = 1, 1
	resumed := list.Output
	list.Output = filepath.Join(dir, "uninterrupted")
	if _, err := command.List(t.Context(), list); err != nil {
		t.Fatal(err)
	}
	list.Output = resumed
	var recorded atomic.Int32
	restore := faults.Set(func(point string) error {
		if point == "recorded" && recorded.Add(1) == 3 {
			return faults.ErrCrash
		}
		return nil
	})
	_, err := command.List(t.Context(), list)
	restore()
	if err == nil || recorded.Load() != 3 || dataset.Committed(list.Output) {
		t.Fatalf("expected interruption at third record, got records=%d err=%v", recorded.Load(), err)
	}
}

func runBucketExamples(t *testing.T, bin, dir, page, outputURL string) {
	t.Helper()
	body := strings.ReplaceAll(read(t, docs.Path(t, page+".md")), "\r\n", "\n")
	lines := strings.Split(body, "\n")
	_, fences, err := manual.Markdown(body)
	if err != nil {
		t.Fatal(err)
	}
	var fixture fixtureFile
	readJSON(t, filepath.Join("testdata", "pages", page+".json"), &fixture)
	// The generated marker list is shared with TestDocsExamples. Only these
	// loopback cases have additional stream, status or endpoint expectations.
	var expected map[string]struct {
		Exit          int
		Stderr        string
		Bindings      []binding
		ShownEndpoint string `json:"shown_endpoint"`
	}
	path := filepath.Join("testdata", "bucket", page+".json")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		readJSON(t, path, &expected)
	}
	// The interrupt closing lines come from the terminal renderer in
	// TestDocsInterruptedSummary. The remaining blocks run in the shell.
	commands := fixture.Generated
	if page == "resume-and-refresh" {
		commands = slices.DeleteFunc(slices.Clone(commands), func(id string) bool { return id == "interrupted-summary" })
	}
	var ran []string
	for _, f := range fences {
		id := generatedMarker(lines, f)
		if !slices.Contains(commands, id) {
			continue
		}
		want := expected[id]
		delete(expected, id)
		ex := exampleCase{ID: id, Shell: "bash", Exit: want.Exit, Stderr: want.Stderr, Bindings: want.Bindings}
		if want.ShownEndpoint != "" {
			// Substitute only in the displayed refusal, never in the command.
			cmd, output, ok := strings.Cut(f.Body, "\n")
			if !ok || outputURL == "" || strings.Count(output, want.ShownEndpoint) != 1 {
				t.Fatalf("%s: expected one displayed destination endpoint", id)
			}
			f.Body = cmd + "\n" + strings.Replace(output, want.ShownEndpoint, outputURL, 1)
		}
		execute(t, bin, dir, f, ex, map[string]string{})
		ran = append(ran, id)
	}
	if len(expected) != 0 {
		t.Fatalf("unused bucket expectations: %v", expected)
	}
	if len(ran) == 0 || !slices.Equal(ran, commands) {
		t.Fatalf("executed %v, want %v", ran, commands)
	}
}

func checkPilotFigures(t *testing.T, dir string) {
	t.Helper()
	var figures struct {
		RSS         int64   `json:"peak_rss_bytes"`
		BytesPerRow float64 `json:"bytes_per_row"`
		Spill       int64   `json:"spill_peak_bytes"`
	}
	readJSON(t, filepath.Join(dir, "sizing.json"), &figures)
	var pilot struct {
		Process struct {
			Peak int64 `json:"peak_rss_bytes"`
		} `json:"process"`
		Output struct {
			Bytes int64 `json:"output_bytes"`
		} `json:"output"`
	}
	if err := json.Unmarshal([]byte(read(t, filepath.Join(dir, "sample.json"))), &pilot); err != nil {
		t.Fatal(err)
	}
	if figures.RSS <= 0 || figures.RSS != pilot.Process.Peak || figures.BytesPerRow != float64(pilot.Output.Bytes)/2 || figures.Spill != 0 {
		t.Fatalf("incorrect pilot projection: %+v, report %+v", figures, pilot)
	}
}

// Both listings request one row per part from the same unchanged fake.
func compareResumedParts(t *testing.T, clean, resumed string) {
	t.Helper()
	var want, got dataset.Manifest
	readJSON(t, filepath.Join(clean, dataset.ManifestName), &want)
	readJSON(t, filepath.Join(resumed, dataset.ManifestName), &got)
	if len(want.Parts) != 4 || len(got.Parts) != len(want.Parts) {
		t.Fatalf("uninterrupted and resumed part counts: %d and %d", len(want.Parts), len(got.Parts))
	}
	for i, part := range want.Parts {
		wantRows, err := parquet.ReadFile[any](filepath.Join(clean, part.Path))
		if err != nil {
			t.Fatal(err)
		}
		gotRows, err := parquet.ReadFile[any](filepath.Join(resumed, got.Parts[i].Path))
		if err != nil || !reflect.DeepEqual(gotRows, wantRows) {
			t.Fatalf("resumed part %d: got %v, want %v (error %v)", i, gotRows, wantRows, err)
		}
	}
}

// Download the conditional manifest and only the parts it selects.
func copyPublishedListing(t *testing.T, remote *s3fake.Server, prefix, dir string) {
	t.Helper()
	copyObject := func(name string) []byte {
		t.Helper()
		obj, ok := remote.Get(prefix + name)
		if !ok || !filepath.IsLocal(name) {
			t.Fatalf("missing or invalid published object %q", name)
		}
		dest := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dest, obj.Data, 0600); err != nil {
			t.Fatal(err)
		}
		return obj.Data
	}
	var m dataset.Manifest
	if err := json.Unmarshal(copyObject(dataset.ManifestName), &m); err != nil {
		t.Fatal(err)
	}
	for _, p := range m.Parts {
		copyObject(p.Path)
	}
}

// The S3 protocol fixtures include both listings of the same deleted
// marker object. The current listing is empty. Versions has two entries.
func deletedFolderPages(t *testing.T) http.Handler {
	t.Helper()
	base := "../../internal/source/s3/client/testdata/versions"
	current := read(t, filepath.Join(base, "deleted-folder-v2.xml"))
	versions := read(t, filepath.Join(base, "deleted-folder.xml"))
	end := read(t, filepath.Join(base, "past-end.xml"))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/bkt" && r.URL.Path != "/bkt/" || q.Get("prefix") != "ai/" {
			t.Errorf("unexpected listing request: %s", r.URL)
			http.Error(w, "unexpected scope", http.StatusBadRequest)
			return
		}
		page := current
		if q.Has("versions") {
			page = versions
			if q.Get("key-marker") != "" {
				page = end
			}
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(page))
	})
}
