// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/azblob"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	azclient "github.com/varveio/swath/internal/source/azblob/client"
	"github.com/varveio/swath/internal/source/gcs"
	gcsclient "github.com/varveio/swath/internal/source/gcs/client"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/keyrange/keyrangetest"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/internal/source/s3"
	s3client "github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
	"github.com/varveio/swath/internal/textout"
)

// routedS3 is a supplied S3 client that names its route (s3.Routed);
// unroutedS3 and suppliedGCS are supplied clients that count nothing.
// None is asked anything here.
type (
	routedS3    struct{ s3.API }
	unroutedS3  struct{ s3.API }
	suppliedGCS struct{ gcs.API }
)

func (routedS3) Route(bucket string) string { return "http://store.example/" + bucket }

// optional names the optional interfaces the pipeline probes a source for.
var optional = map[string]func(any) bool{
	"Advancing": is[source.Advancing], "Capable": is[source.Capable], "Contended": is[source.Contended], "Excluder": is[source.Excluder],
	"Faulted": is[source.Faulted], "Fencing": is[source.Fencing], "Identified": is[source.Identified], "Live": is[source.Live],
	"MultiPrefix": is[source.MultiPrefix],
	"NoPrior":     is[interface{ NoPrior() string }], "Priced": is[source.Priced], "Reporter": is[source.Reporter], "Requested": is[source.Requested],
	"Resumable": is[source.Resumable], "Reusing": is[source.Reusing], "SeedTimed": is[source.SeedTimed], "Seeded": is[source.Seeded],
	"Traced": is[source.Traced],
}

func is[I any](v any) bool { _, ok := v.(I); return ok }

// TestRegisteredSources opens every listing mode of every registered
// provider as the command does, through registry.Lookup(root).Open, and
// checks the source this package joins: it has exactly the optional
// interfaces of its mode (one missing silently turns its capability off,
// one too many promises what the mode cannot do), its capabilities are the
// mode's, as is its schema, it lists the fixture's entries in byte order
// and counts them, restarted after a key where its mode resumes too, and a supplied
// client that counts nothing reports zero activity. A
// scheme registered without a row here fails, as does a row whose provider
// is not registered.
func TestRegisteredSources(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")

	s3keys, gcsKeys, azKeys := s3test.Keys(20, 3), gcstest.Keys(20), azblobtest.Keys()[:20]
	slices.Sort(s3keys)
	slices.Sort(gcsKeys)
	slices.Sort(azKeys)
	s3ep, gcsep := s3test.Bucket(t, s3keys), gcstest.Bucket(t, gcsKeys, 0)
	r2 := s3test.Serve(t, s3test.NewR2(treeKeys))
	az := azblobtest.Serve(t, azKeys)
	azRoot := "az://" + az.Account + "/" + az.Container
	azOptions := func(o azblob.Options) *azblob.Options {
		o.Endpoint, o.Anonymous = azblobBase(az), true
		return &o
	}
	dirs := azblobtest.NewTreeStore([]string{"a-b", "a/x", "a/y/z", "b", "c/"})
	hns := httptest.NewServer(azblobtest.TreeHandler(dirs, "acct", "c"))
	t.Cleanup(hns.Close)
	blobs := map[string]verceltest.Blob{}
	for _, k := range treeKeys {
		blobs[k] = verceltest.Blob{Size: 1, UploadedAt: time.Unix(1_700_000_000, 0), ETag: `"e"`}
	}
	ns := hdfstest.New()
	ns.Add("/a-b", "/a/", "/a/x", "/a/y/", "/a/y/z", "/b", "/c/")
	local := t.TempDir()
	for _, d := range []string{"a/y", "c"} {
		if err := os.MkdirAll(filepath.Join(local, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"a-b", "a/x", "a/y/z", "b"} {
		if err := os.WriteFile(filepath.Join(local, f), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var versions, versionIDs []string // restartVersions' entries
	for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
		versions, versionIDs = append(versions, k, k, k), append(versionIDs, "1", "2", "3")
	}
	var generations []string // the GCS fake's, by key
	for i := range gcsKeys {
		generations = append(generations, strconv.Itoa(1700000000000000+i))
	}
	genep := s3test.Serve(t, allGenerations(gcstest.Handler(gcsKeys, 0))) + gcstest.Path
	blobVersions := []azclient.Item{{Name: "a", Entry: azclient.Entry{VersionID: "1"}}, {Name: "a", Entry: azclient.Entry{VersionID: "2", IsCurrentVersion: true}}, {Name: "b", Entry: azclient.Entry{VersionID: "3", IsCurrentVersion: true}}}
	dirKeys := []string{"a-b", "a/", "a/x", "a/y/", "a/y/z", "b", "c/"}

	walk := []string{"Advancing", "Capable", "Faulted", "Identified", "Live", "Reporter", "Requested"}
	ranges := append([]string{"Contended", "Fencing", "MultiPrefix", "Resumable", "Reusing", "SeedTimed", "Seeded", "Traced"}, walk...)
	with := func(have []string, more ...string) []string { return append(slices.Clone(have), more...) }
	priced := with(ranges, "Priced")
	parallel := source.Capabilities{Resume: true, Seek: source.SeekFabricable, Order: source.OrderBytes}
	sequential := source.Capabilities{Resume: true, Seek: source.SeekTokenOnly, Order: source.OrderBytes}
	folders := source.Capabilities{Resume: true, Seek: source.SeekTokenOnly, Order: source.OrderNone}
	noResume := func(c source.Capabilities) source.Capabilities { c.Resume = false; return c }
	modes := []struct {
		name    string
		root    string
		options any
		has     []string // of optional
		caps    source.Capabilities
		counted bool // the built client: its activity is live
		schema  schema.Info
		keys    []string // nil: the fixture serves no listing of the mode
		ids     []string // of a versions listing: each entry's version or generation
	}{
		{"s3", "s3://bkt", &s3.Options{Endpoint: s3ep, Anonymous: true}, priced, parallel, true, s3.Schema.Info, s3keys, nil},
		{"s3 versions", "s3://bkt", &s3.Options{Endpoint: s3test.Serve(t, http.HandlerFunc(serveVersions)), Anonymous: true, AllVersions: true}, priced, parallel, true, s3.VersionsSchema.Info, versions, versionIDs},
		{"s3 versions, supplied client", "s3://bkt", &s3.Options{Client: restartVersions{}, AllVersions: true, Policy: keyrange.Policy{Sequential: true, PageSize: 2}}, priced, noResume(sequential), false, s3.VersionsSchema.Info, versions, versionIDs},
		{"s3 sequential", "s3://bkt", &s3.Options{Endpoint: s3ep, Anonymous: true, Policy: keyrange.Policy{Sequential: true}}, priced, sequential, true, s3.Schema.Info, s3keys, nil},
		{"s3 capped", "s3://bkt", &s3.Options{Endpoint: s3ep, Anonymous: true, Policy: keyrange.Policy{Sequential: true, MaxKeys: 5}}, priced, noResume(sequential), true, s3.Schema.Info, s3keys[:5], nil},
		{"s3 routed client", "s3://bkt", &s3.Options{Client: routedS3{}}, priced, parallel, false, s3.Schema.Info, nil, nil},
		{"s3 unrouted client", "s3://bkt", &s3.Options{Client: unroutedS3{}}, priced, noResume(parallel), false, s3.Schema.Info, nil, nil},
		{"s3 tree", "s3://bkt", &s3.Options{Endpoint: r2, Anonymous: true, Listing: s3.ListingTree}, with(walk, "NoPrior", "Priced", "Resumable"), folders, true, s3.Schema.Info, treeKeys, nil},
		{"gcs", "gs://bkt", &gcs.Options{Endpoint: gcsep, Anonymous: true}, priced, parallel, true, gcs.Schema.Info, gcsKeys, nil},
		{"gcs generations", "gs://bkt", &gcs.Options{Endpoint: genep, Anonymous: true, AllVersions: true}, priced, parallel, true, gcs.GenerationSchema.Info, gcsKeys, generations},
		{"gcs sequential", "gs://bkt", &gcs.Options{Endpoint: gcsep, Anonymous: true, Policy: keyrange.Policy{Sequential: true}}, priced, sequential, true, gcs.Schema.Info, gcsKeys, nil},
		{"gcs capped", "gs://bkt", &gcs.Options{Endpoint: gcsep, Anonymous: true, Policy: keyrange.Policy{Sequential: true, MaxKeys: 5}}, priced, noResume(sequential), true, gcs.Schema.Info, gcsKeys[:5], nil},
		{"gcs supplied client", "gs://bkt", &gcs.Options{Client: suppliedGCS{}}, priced, noResume(parallel), false, gcs.Schema.Info, nil, nil},
		{"azblob", azRoot, azOptions(azblob.Options{}), ranges, parallel, true, azblob.Schema.Info, azKeys, nil},
		{"azblob sequential", azRoot, azOptions(azblob.Options{Policy: keyrange.Policy{Sequential: true}}), ranges, sequential, true, azblob.Schema.Info, azKeys, nil},
		{"azblob capped", azRoot, azOptions(azblob.Options{Policy: keyrange.Policy{Sequential: true, MaxKeys: 5}}), ranges, noResume(sequential), true, azblob.Schema.Info, azKeys[:5], nil},
		{"azblob supplied client", azRoot, &azblob.Options{Client: azblobtest.NewStore(azKeys)}, ranges, noResume(parallel), false, azblob.Schema.Info, azKeys, nil},
		{"azblob versions, supplied client", azRoot, &azblob.Options{Client: azblobtest.NewEntryStore(blobVersions), AllVersions: true}, ranges, noResume(parallel), false, azblob.VersionSchema.Info, []string{"a", "a", "b"}, []string{"1", "2", "3"}},
		{"azblob hierarchical", "az://acct/c", &azblob.Options{Endpoint: hns.URL, Anonymous: true}, walk, source.Capabilities{Seek: source.SeekNone, Order: source.OrderOther}, true, azblob.Schema.Info, dirKeys, nil},
		{"vercel", "vercel://" + verceltest.Store, &vercel.Options{Token: verceltest.Token, HTTPClient: verceltest.New(blobs).Client()}, with(walk, "Resumable"), folders, true, vercel.Schema.Info, treeKeys, nil},
		{"hdfs", "hdfs://ns1", &hdfs.Options{NameNodes: []string{ns.NameNode(t, 0).URL}}, with(walk, "Resumable"), folders, true, hdfs.Schema.Info, dirKeys, nil},
		{"local", local, &localfs.Options{}, []string{"Capable", "Excluder", "Reporter"}, source.Capabilities{Seek: source.SeekNone, Order: source.OrderNone}, false, localfs.Schema.Info, dirKeys, nil},
	}

	covered, registered := map[string]bool{}, map[string]bool{}
	for _, c := range modes {
		scheme, _, ok := strings.Cut(c.root, "://")
		if !ok {
			scheme = ""
		}
		covered[scheme] = true
	}
	for _, f := range registry.Factories() {
		registered[f.Scheme] = true
	}
	if !maps.Equal(covered, registered) {
		t.Fatalf("the modes cover schemes %q, the registered ones are %q", slices.Sorted(maps.Keys(covered)), slices.Sorted(maps.Keys(registered)))
	}

	for _, c := range modes {
		t.Run(c.name, func(t *testing.T) {
			open := func() registry.Source {
				src, err := factory(t, c.root).Open(context.Background(), registry.Request{Root: c.root, Options: c.options, Workers: 2, Warn: func(string, string) {}})
				if err != nil {
					t.Fatal(err)
				}
				return src
			}
			src := open()
			var has []string
			for name, probe := range optional {
				if probe(src) {
					has = append(has, name)
				}
			}
			slices.Sort(has)
			if want := slices.Sorted(slices.Values(c.has)); !slices.Equal(has, want) {
				t.Errorf("the registered source is %q, want %q", has, want)
			}
			if got := src.(source.Capable).Capabilities(); got != c.caps {
				t.Errorf("capabilities %+v, want %+v", got, c.caps)
			}
			if got := src.Schema().ID; got != c.schema.ID {
				t.Errorf("schema %s, want %s", got, c.schema.ID)
			}
			if c.keys != nil {
				checkListed(t, src, c.keys, c.ids)
			}
			if c.keys != nil && c.caps.Resume {
				again, after := open(), c.keys[len(c.keys)/2]
				if err := again.(source.Resumable).Restart(after); err != nil {
					t.Fatal(err)
				}
				rest := slices.IndexFunc(c.keys, func(k string) bool { return k > after })
				checkListed(t, again, c.keys[rest:], c.ids[min(rest, len(c.ids)):])
			}
			rq, ok := src.(source.Requested)
			if !ok {
				return
			}
			attempts, answered := rq.Requests().Attempts, src.(source.Live).Answered()
			th, to := src.(source.Faulted).Faults()
			switch {
			case !c.counted && (rq.Requests() != (source.Requests{}) || answered != 0 || th != 0 || to != 0):
				t.Error("a supplied client that counts nothing reports activity")
			case c.counted && c.keys != nil && (attempts == 0 || answered == 0):
				t.Error("client activity does not reach the registered source")
			}
		})
	}
}

// checkListed lists src and requires the keys want, in order, counted, and
// of a versions listing their ids.
func checkListed(t *testing.T, src registry.Source, want, ids []string) {
	t.Helper()
	rows, st := listJSONL(t, src)
	var keys, listed []string
	for _, r := range rows {
		keys = append(keys, r.Key)
		id := r.VersionID
		if r.Generation != 0 {
			id = strconv.FormatInt(r.Generation, 10)
		}
		listed = append(listed, id)
	}
	if len(ids) != 0 && !slices.Equal(listed, ids) {
		t.Errorf("listed the versions %q, want %q", listed, ids)
	}
	if !slices.Equal(keys, want) || st.Rows != int64(len(want)) || src.Listed() != int64(len(want)) {
		t.Errorf("listed %q (stats %+v, Listed %d), want %q", keys, st, src.Listed(), want)
	}
}

// TestRegisteredRefusedPrefix: every store on the range engine that refuses
// the listing of the includes' shared prefix is asked for it once, then
// listed prefix by prefix, in full.
func TestRegisteredRefusedPrefix(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "us-east-1")
	prefixes := []string{"r/a/", "r/b/", "r/c/"} // r/b/ holds nothing
	var keys, want []string
	for i := range 1500 { // more than a page each
		want = append(want, fmt.Sprintf("r/a/%04d", i), fmt.Sprintf("r/c/%04d", i))
		keys = append(keys, fmt.Sprintf("r/ab/%04d", i))
	}
	keys = append(keys, want...)
	slices.Sort(keys)
	slices.Sort(want)
	for _, c := range []struct {
		name, root string
		store      http.Handler
		options    func(endpoint string) any
	}{
		{"s3", "s3://bkt/r/", s3test.Handler(s3test.Backend(t, keys)), func(e string) any { return &s3.Options{Endpoint: e, Anonymous: true} }},
		{"gcs", "gs://bkt/r/", gcstest.Handler(keys, 0), func(e string) any { return &gcs.Options{Endpoint: e + gcstest.Path, Anonymous: true} }},
		{"azblob", "az://acct/c/r/", azblobtest.Handler(azblobtest.NewStore(keys), "acct", "c"), func(e string) any { return &azblob.Options{Endpoint: e, Anonymous: true, Flat: true} }},
	} {
		t.Run(c.name, func(t *testing.T) {
			policy := keyrangetest.NewRestricted(prefixes...)
			src, err := factory(t, c.root).Open(context.Background(), registry.Request{Root: c.root, Options: c.options(s3test.Serve(t, policy.Handler(c.store))), Workers: 2, Warn: func(string, string) {}})
			if err != nil {
				t.Fatal(err)
			}
			_ = policy.Refused() // Azure's namespace probe
			mp := src.(source.MultiPrefix)
			if err := mp.ResolvePrefixes(context.Background(), prefixes); err != nil {
				t.Fatal(err)
			}
			checkListed(t, src, want, nil)
			if refused, listed := policy.Refused(), mp.ListedPrefixes(); !slices.Equal(refused, []string{"r/"}) || !slices.Equal(listed, prefixes) {
				t.Errorf("refused %q, listed %q; want one request for r/, then %q", refused, listed, prefixes)
			}
		})
	}
}

// jsonRow is what the tests read of a listed row.
type jsonRow struct {
	Key        string `json:"key"`
	VersionID  string `json:"version_id"`
	Generation int64  `json:"generation"`
}

// listJSONL runs src through the order stage as ordered JSONL and reads it.
func listJSONL(t *testing.T, src registry.Source) ([]jsonRow, order.Stats) {
	t.Helper()
	var buf bytes.Buffer
	out, err := textout.Open(textout.Config{Format: textout.JSONL, Stdout: &buf})
	if err != nil {
		t.Fatal(err)
	}
	defer out.Abort()
	st, _, err := src.Run(context.Background(), registry.Env{Text: out, Order: order.Options{Workers: 2, Budget: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Commit(context.Background(), out.Rows()); err != nil {
		t.Fatal(err)
	}
	var rows []jsonRow
	for d := json.NewDecoder(&buf); d.More(); {
		var r jsonRow
		if err := d.Decode(&r); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, r)
	}
	return rows, st
}

// TestRegisteredRestart checks observable restart through source.Resumable:
// complete keys stay excluded, remaining groups retain their entries in order,
// and built-client activity still reaches the registered source.
func TestRegisteredRestart(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "us-east-1")
	s3keys, gcsKeys, azKeys := s3test.Keys(40, 3), gcstest.Keys(40), azblobtest.Keys()[:40]
	az := azblobtest.Serve(t, azKeys)
	grouped := []string{"a", "b", "c", "d", "e", "f"}
	for _, c := range []struct {
		name, root      string
		options         any
		keys            []string
		groups, counted bool
	}{
		{"s3", "s3://bkt", &s3.Options{Endpoint: s3test.Bucket(t, s3keys), Anonymous: true}, s3keys, false, true},
		{"gcs", "gs://bkt", &gcs.Options{Endpoint: gcstest.Bucket(t, gcsKeys, 0), Anonymous: true}, gcsKeys, false, true},
		{"azblob", "az://" + az.Account + "/" + az.Container, &azblob.Options{Endpoint: strings.TrimSuffix(az.Endpoint, "/"+az.Account), Anonymous: true}, azKeys, false, true},
		{"s3 versions", "s3://bkt", &s3.Options{Client: restartVersions{}, AllVersions: true, Policy: keyrange.Policy{Sequential: true, PageSize: 2}}, grouped, true, false},
		{"gcs generations", "gs://bkt", &gcs.Options{Client: restartGenerations{}, AllVersions: true, Policy: keyrange.Policy{Sequential: true, PageSize: 2}}, grouped, true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, err := registry.Lookup(c.root)
			if err != nil {
				t.Fatal(err)
			}
			src, err := f.Open(context.Background(), registry.Request{Root: c.root, Options: c.options, Workers: 2, Warn: func(string, string) {}})
			if err != nil {
				t.Fatal(err)
			}
			keys := slices.Sorted(slices.Values(c.keys))
			after := keys[len(keys)/2]
			if err := src.(source.Resumable).Restart(after); err != nil {
				t.Fatal(err)
			}
			listed, st := listJSONL(t, src)
			type row struct{ Key, VersionId string }
			var got, want []row
			for _, r := range listed {
				id := r.VersionID
				if c.groups && r.Generation != 0 {
					id = strconv.FormatInt(r.Generation, 10)
				}
				got = append(got, row{r.Key, id})
			}
			for _, k := range keys[len(keys)/2+1:] {
				if c.groups {
					for _, id := range []string{"1", "2", "3"} {
						want = append(want, row{k, id})
					}
				} else {
					want = append(want, row{Key: k})
				}
			}
			if !slices.Equal(got, want) || st.Rows != int64(len(want)) || src.Listed() != int64(len(want)) {
				t.Fatalf("after %q: rows=%+v want=%+v stats=%+v listed=%d", after, got, want, st, src.Listed())
			}
			if c.groups && st.DistinctKeys != int64(len(keys)-len(keys)/2-1) {
				t.Fatalf("groups=%d stats=%+v", st.DistinctKeys, st)
			}
			if c.counted && (src.(source.Live).Answered() == 0 || src.(source.Requested).Requests().Attempts == 0) {
				t.Error("client activity does not reach the registered source")
			}
		})
	}
}

// Each remaining key has three entries, so pages of two split groups. The
// prefix is honored: the end check lists the last key's versions by it.
type restartVersions struct{ s3.API }

func (restartVersions) ListObjectVersions(_ context.Context, in *s3client.VersionsInput) (*s3client.VersionPage, error) {
	var rows []s3client.Version
	for _, key := range []string{"a", "b", "c", "d", "e", "f"} {
		for _, id := range []string{"1", "2", "3"} {
			if !strings.HasPrefix(key, in.Prefix) {
				continue
			}
			if key > in.KeyMarker || key == in.KeyMarker && in.VersionIDMarker != "" && id > in.VersionIDMarker {
				rows = append(rows, s3client.Version{Object: s3client.Object{Key: key}, VersionID: id, DeleteMarker: id == "2"})
			}
		}
	}
	out := &s3client.VersionPage{Versions: rows}
	if len(rows) > in.MaxKeys {
		out.Versions, out.IsTruncated = rows[:in.MaxKeys], true
		last := out.Versions[len(out.Versions)-1]
		out.NextKeyMarker, out.NextVersionIDMarker = last.Key, last.VersionID
	}
	return out, nil
}

// serveVersions is ListObjectVersions over restartVersions.
func serveVersions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	n, err := strconv.Atoi(cmp.Or(q.Get("max-keys"), "1000"))
	if err != nil || !q.Has("versions") {
		http.Error(w, "not a versions listing", http.StatusBadRequest)
		return
	}
	page, _ := restartVersions{}.ListObjectVersions(r.Context(), &s3client.VersionsInput{Prefix: q.Get("prefix"), KeyMarker: q.Get("key-marker"), VersionIDMarker: q.Get("version-id-marker"), MaxKeys: n})
	fmt.Fprintf(w, "<ListVersionsResult><IsTruncated>%t</IsTruncated>", page.IsTruncated)
	if page.IsTruncated {
		fmt.Fprintf(w, "<NextKeyMarker>%s</NextKeyMarker><NextVersionIdMarker>%s</NextVersionIdMarker>", page.NextKeyMarker, page.NextVersionIDMarker)
	}
	for _, v := range page.Versions {
		element := "Version"
		if v.DeleteMarker {
			element = "DeleteMarker"
		}
		fmt.Fprintf(w, "<%s><Key>%s</Key><VersionId>%s</VersionId><IsLatest>%t</IsLatest><LastModified>2026-11-29T00:00:00.000Z</LastModified></%[1]s>", element, v.Key, v.VersionID, v.VersionID == "1")
	}
	fmt.Fprint(w, "</ListVersionsResult>")
}

// allGenerations refuses an objects.list that does not ask for every
// generation.
func allGenerations(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/o") && r.URL.Query().Get("versions") != "true" {
			http.Error(w, `{"error":{"code":400,"message":"versions is not true"}}`, http.StatusBadRequest)
			return
		}
		h.ServeHTTP(w, r)
	})
}

type restartGenerations struct{}

func (restartGenerations) List(_ context.Context, in *gcsclient.ListInput) (*gcsclient.Page, error) {
	var rows []gcsclient.Object
	for _, key := range []string{"a", "b", "c", "d", "e", "f"} {
		if key >= in.StartOffset && (in.EndOffset == "" || key < in.EndOffset) {
			for id := int64(1); id <= 3; id++ {
				rows = append(rows, gcsclient.Object{Name: key, Generation: id})
			}
		}
	}
	start := 0
	if in.PageToken != "" {
		start, _ = strconv.Atoi(in.PageToken)
	}
	end := min(len(rows), start+in.MaxResults)
	out := &gcsclient.Page{Items: rows[start:end]}
	if end < len(rows) {
		out.NextPageToken = strconv.Itoa(end)
	}
	return out, nil
}

func TestRegisteredLocators(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "us-east-1")
	az := azblobtest.Serve(t, []string{"a"})
	const prefix = "literal%2F+?x#frag/&=x"
	for _, c := range []struct {
		root, kind, container, endpoint string
		options                         any
	}{
		{"s3://bkt/" + prefix, "s3", "bkt", s3test.Bucket(t, nil), &s3.Options{Anonymous: true}},
		{"gs://bkt/" + prefix, "gcs", "bkt", gcstest.Bucket(t, nil, 0), &gcs.Options{Anonymous: true}},
		{"az://" + az.Account + "/" + az.Container + "/" + prefix, "azure", az.Container, strings.TrimSuffix(az.Endpoint, "/"+az.Account), &azblob.Options{Client: azblobtest.NewStore(nil)}},
	} {
		t.Run(c.kind, func(t *testing.T) {
			f, err := registry.Lookup(c.root)
			if err != nil {
				t.Fatal(err)
			}
			fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
			flagged := f.RegisterFlags(fs, false)
			if err := fs.Parse([]string{"--anonymous", "--endpoint-url", c.endpoint}); err != nil {
				t.Fatal(err)
			}
			for _, opt := range []any{c.options, flagged} {
				src, err := f.Open(context.Background(), registry.Request{Root: c.root, Options: opt, Workers: 2, Warn: func(string, string) {}})
				if err != nil {
					t.Fatal(err)
				}
				want := source.Locator{Kind: c.kind, Root: c.root, Container: c.container}
				if got := src.Locator(); got != want {
					t.Errorf("locator=%+v want=%+v", got, want)
				}
			}
			if got, err := f.KeyPrefix(c.root); err != nil || got != prefix {
				t.Errorf("prefix=%q err=%v", got, err)
			}
			if f.WithPrefix == nil {
				t.Fatal("no WithPrefix: an --include cannot narrow the listing")
			}
			const replacement = "new/%2F+?q#f&=value"
			root := f.WithPrefix(c.root, replacement)
			if want := strings.TrimSuffix(c.root, prefix) + replacement; root != want {
				t.Errorf("root=%q want=%q", root, want)
			}
			if got, err := f.KeyPrefix(root); err != nil || got != replacement {
				t.Errorf("new prefix=%q err=%v", got, err)
			}
			for _, invalid := range []string{"invalid", strings.Split(c.root, "://")[0] + ":///prefix"} {
				if got := f.WithPrefix(invalid, replacement); got != invalid {
					t.Errorf("invalid root=%q changed to %q", invalid, got)
				}
				if _, err := f.KeyPrefix(invalid); err == nil {
					t.Errorf("invalid root=%q accepted", invalid)
				}
			}
		})
	}
	sasPrefix := "literal%2F+#frag/&=x"
	root := "az://acct/c/" + sasPrefix + "?sv=2026-01-01&sig=secret"
	f, err := registry.Lookup(root)
	if err != nil {
		t.Fatal(err)
	}
	src, err := f.Open(context.Background(), registry.Request{Root: root, Options: &azblob.Options{Client: azblobtest.NewStore(nil)}, Workers: 1, Warn: func(string, string) {}})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := src.Locator(), (source.Locator{Kind: "azure", Root: "az://acct/c/" + sasPrefix, Container: "c"}); got != want {
		t.Errorf("SAS locator=%+v want=%+v", got, want)
	}
	if got, want := registry.Redact(root), "az://acct/c/"+sasPrefix+"?"+azblob.RedactedSAS; got != want {
		t.Errorf("root redaction=%q want=%q", got, want)
	}
}

func TestRegisteredEndpointRefusals(t *testing.T) {
	s3test.NoCredentials(t)
	az := azblobtest.Serve(t, []string{"a"})
	for _, c := range []struct {
		root, endpoint string
		options        func(string) any
	}{
		{"s3://bkt", s3test.Bucket(t, []string{"a"}), func(ep string) any { return &s3.Options{Anonymous: true, Endpoint: ep} }},
		{"gs://bkt", gcstest.Bucket(t, []string{"a"}, 0), func(ep string) any { return &gcs.Options{Anonymous: true, Endpoint: ep} }},
		{"az://" + az.Account + "/" + az.Container, strings.TrimSuffix(az.Endpoint, "/"+az.Account), func(ep string) any { return &azblob.Options{Anonymous: true, Endpoint: ep} }},
	} {
		f, err := registry.Lookup(c.root)
		if err != nil {
			t.Fatal(err)
		}
		live := strings.Replace(c.endpoint, "http://", "http://user:s3cret@", 1)
		for _, ep := range []string{live, "http://user:s3cret@127.0.0.1:1", "https://user:s3cret@store.example/base/", "http://:s3cret@h", "http://[broken", "not-a-url", "ftp://store.example"} {
			t.Run(c.root+"/"+ep, func(t *testing.T) {
				fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
				flagged := f.RegisterFlags(fs, false)
				if err := fs.Parse([]string{"--anonymous", "--endpoint-url", ep}); err != nil {
					t.Fatal(err)
				}
				for _, opt := range []any{c.options(ep), flagged} {
					_, err := f.Open(context.Background(), registry.Request{Root: c.root, Options: opt, Workers: 1, Warn: func(string, string) {}})
					if err == nil || strings.Contains(err.Error(), "s3cret") {
						t.Errorf("endpoint refusal: %v", err)
					}
				}
			})
		}
	}
}

func TestRegisteredPoolSizeReported(t *testing.T) {
	az := azblobtest.Serve(t, []string{"a", "b"})
	for _, c := range []struct {
		root    string
		options any
	}{
		{"gs://bkt", &gcs.Options{Anonymous: true, Endpoint: gcstest.Bucket(t, []string{"a", "b"}, 0)}},
		{"az://" + az.Account + "/" + az.Container, &azblob.Options{Anonymous: true, Endpoint: strings.TrimSuffix(az.Endpoint, "/"+az.Account)}},
	} {
		f, err := registry.Lookup(c.root)
		if err != nil {
			t.Fatal(err)
		}
		for workers, want := range map[int]int64{1: 1, 40: 3} {
			src, err := f.Open(context.Background(), registry.Request{Root: c.root, Options: c.options, Workers: workers, Warn: func(string, string) {}})
			if err != nil {
				t.Fatal(err)
			}
			st, _, err := src.Run(context.Background(), registry.Env{Count: true, Order: order.Options{Workers: workers}})
			if err != nil || st.Rows != 2 {
				t.Fatalf("%s: stats=%+v err=%v", c.root, st, err)
			}
			encoded, err := json.Marshal(src.(source.Reporter).Report().Stats)
			if err != nil {
				t.Fatal(err)
			}
			var report struct {
				Counters struct{ Values map[string]int64 }
			}
			if err := json.Unmarshal(encoded, &report); err != nil {
				t.Fatal(err)
			}
			if got := report.Counters.Values["transport.pool_size"]; got != want || report.Counters.Values["attempts"] == 0 {
				t.Errorf("%s workers=%d: pool=%d want=%d attempts=%d", c.root, workers, got, want, report.Counters.Values["attempts"])
			}
		}
	}
}
