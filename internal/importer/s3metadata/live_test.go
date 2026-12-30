// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/source/objhttp"
)

const (
	tableBucketARN = "arn:aws:s3tables:eu-west-1:123456789012:bucket/aws-s3"
	tableARN       = tableBucketARN + "/table/0cac1d06"
)

// inventoryConfig is a GetBucketMetadataConfiguration answer with an
// inventory table in a state.
func inventoryConfig(state, status, more string) string {
	return `<GetBucketMetadataConfigurationResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><MetadataConfigurationResult>
		<DestinationResult><TableBucketType>aws</TableBucketType><TableBucketArn>` + tableBucketARN + `</TableBucketArn><TableNamespace>b_logs"x</TableNamespace></DestinationResult>
		<JournalTableConfigurationResult><TableStatus>ACTIVE</TableStatus><TableName>journal</TableName></JournalTableConfigurationResult>
		<InventoryTableConfigurationResult><ConfigurationState>` + state + `</ConfigurationState><TableStatus>` + status + `</TableStatus>` + more + `<TableName>inventory-2</TableName><TableArn>` + tableARN + `</TableArn></InventoryTableConfigurationResult>
		</MetadataConfigurationResult></GetBucketMetadataConfigurationResult>`
}

// fakeS3 is an S3 that answers every request with status and body, set as
// the endpoint the SDK uses, with credentials of a profile named p whose
// keys are in the config file; it returns the requests it got.
func fakeS3(t *testing.T, status int, body string) *[]string {
	t.Helper()
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method+" "+r.URL.String()+" "+r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/xml")
		if status == http.StatusMovedPermanently {
			w.Header().Set("x-amz-bucket-region", "eu-west-1")
		}
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	cfg := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(cfg, []byte("[profile p]\naws_access_key_id = PROFILEKEY\naws_secret_access_key = profilesecret\nregion = eu-west-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]string{"AWS_ENDPOINT_URL_S3": srv.URL, "AWS_CONFIG_FILE": cfg, "AWS_SHARED_CREDENTIALS_FILE": cfg + ".none", "AWS_ACCESS_KEY_ID": "ENVKEY",
		"AWS_SECRET_ACCESS_KEY": "envsecret", "AWS_SESSION_TOKEN": "envtoken", "AWS_PROFILE": "", "AWS_REGION": "", "AWS_DEFAULT_REGION": "", "AWS_MAX_ATTEMPTS": "1"} {
		t.Setenv(k, v)
	}
	return &got
}

// TestResolve: the inventory table S3 names is the one read, by the names
// it returns, its identifiers quoted, in the table bucket's region.
func TestResolve(t *testing.T) {
	got := fakeS3(t, http.StatusOK, inventoryConfig("ENABLED", "ACTIVE", ""))
	tb, err := openLive(context.Background(), "logs", cli.S3Access{Region: "us-west-2"})
	if err != nil {
		t.Fatal(err)
	}
	if len(*got) != 1 || !strings.HasPrefix((*got)[0], "GET /logs?metadataConfiguration") || !strings.Contains((*got)[0], "Credential=ENVKEY/") || !strings.Contains((*got)[0], "/us-west-2/s3/") {
		t.Errorf("requests %q", *got)
	}
	if id := (TableID{ARN: tableARN, Namespace: `b_logs"x`, Name: "inventory-2"}); tb.id() != id || tb.bucket != "logs" {
		t.Errorf("table %+v of %s, want %+v", tb.id(), tb.bucket, id)
	}
	if want := "CREATE SECRET (TYPE s3, PROVIDER credential_chain, CHAIN 'env', REGION 'eu-west-1');\nATTACH '" + tableBucketARN + "' AS c (TYPE iceberg, ENDPOINT_TYPE s3_tables);\n"; tb.setup != want {
		t.Errorf("setup %s, want %s", tb.setup, want)
	}
	if got, want := tb.at(5), `c."b_logs""x"."inventory-2" AT (VERSION => 5)`; got != want {
		t.Errorf("reads %s, want %s", got, want)
	}
	// A string literal: given the bare identifier, duckdb 2.0 prints a deprecation
	// warning on stdout, ahead of the rows (seen on a live table).
	if want := `'c."b_logs""x"."inventory-2"'`; tb.catalog != want {
		t.Errorf("catalog %s, want %s", tb.catalog, want)
	}
}

// TestResolveCredentialRules: the lookup takes its credentials by a
// listing's rules. An access key in the environment without its secret is
// refused before any request, not dropped for the profile's keys.
func TestResolveCredentialRules(t *testing.T) {
	got := fakeS3(t, http.StatusOK, inventoryConfig("ENABLED", "ACTIVE", ""))
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_SESSION_TOKEN", "")
	_, err := openLive(context.Background(), "logs", cli.S3Access{Profile: "p"})
	var ce *objhttp.CredentialError
	if !errors.As(err, &ce) || !strings.Contains(err.Error(), "AWS_ACCESS_KEY_ID is set without AWS_SECRET_ACCESS_KEY") {
		t.Fatalf("%v, want the lone access key refused", err)
	}
	if len(*got) != 0 {
		t.Fatalf("requests %q, want none", *got)
	}
}

// TestResolveRefuses: a bucket without a live inventory table that holds
// all of it is refused before duckdb is looked for, each state saying what
// it is.
func TestResolveRefuses(t *testing.T) {
	s3err := func(code string) string {
		return `<Error><Code>` + code + `</Code><Message>no</Message></Error>`
	}
	for name, c := range map[string]struct {
		status int
		body   string
		want   string
	}{
		"disabled":        {200, inventoryConfig("DISABLED", "", ""), "is DISABLED, not ENABLED"},
		"backfilling":     {200, inventoryConfig("ENABLED", "BACKFILLING", ""), "is BACKFILLING, not ACTIVE"},
		"failed":          {200, inventoryConfig("ENABLED", "FAILED", "<Error><ErrorCode>AccessDeniedWritingToTable</ErrorCode><ErrorMessage>m</ErrorMessage></Error>"), "is FAILED, not ACTIVE: it does not hold the whole bucket (AccessDeniedWritingToTable: m)"},
		"no inventory":    {200, `<GetBucketMetadataConfigurationResult><MetadataConfigurationResult><DestinationResult/></MetadataConfigurationResult></GetBucketMetadataConfigurationResult>`, "has no live inventory table"},
		"no names":        {200, strings.ReplaceAll(inventoryConfig("ENABLED", "ACTIVE", ""), tableBucketARN, ""), "did not name the inventory table"},
		"absent":          {404, s3err("MetadataConfigurationNotFound"), "bucket logs has no S3 Metadata configuration"},
		"no bucket":       {404, s3err("NoSuchBucket"), "NoSuchBucket"},
		"denied":          {403, s3err("AccessDenied"), "s3:GetBucketMetadataTableConfiguration"},
		"a region's away": {301, s3err("PermanentRedirect"), "another region (eu-west-1); name it with --s3-region"},
	} {
		t.Run(name, func(t *testing.T) {
			fakeS3(t, c.status, c.body)
			out, rep, err := importInto(t, Options{Source: "s3://logs", DuckDB: "no-such-duckdb"}, openSource)
			if err == nil || !strings.Contains(err.Error(), c.want) || errors.Is(err, importer.ErrDuckDB) {
				t.Fatalf("%v; want %q", err, c.want)
			}
			if rep.Rows != 0 || dataset.Committed(out) {
				t.Fatalf("report %+v", rep)
			}
		})
	}
}

// fakeDuckDB is a duckdb that answers for the extension's catalog
// functions, which need AWS: a script that prints history (a printf format)
// for the snapshots and fails the routing pass; it writes each session's
// credentials and SQL to log.
func fakeDuckDB(t *testing.T, history string) (bin, log string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("the fake duckdb is a shell script")
	}
	dir := t.TempDir()
	bin, log = filepath.Join(dir, "duckdb"), filepath.Join(dir, "log")
	script := `#!/bin/sh
if [ "$1" = --version ]; then echo v2.0.0; exit 0; fi
sql=$(cat)
printf 'SESSION %s %s [%s]\n%s\n' "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" "$AWS_SESSION_TOKEN" "$sql" >> '` + log + `'
case "$sql" in
*iceberg_snapshots*) printf '` + history + `';;
*DESCRIBE*) echo column_name,column_type
	for c in bucket key sequence_number version_id e_tag storage_class; do echo $c,VARCHAR; done
	echo is_delete_marker,BOOLEAN; echo size,BIGINT; echo last_modified_date,TIMESTAMP;;
*ntile*) printf 'b\n6D\n';;
*PARTITION_BY*) echo "the pinned read failed" >&2; exit 1;;
*) echo 1; echo 1;;
esac
`
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin, log
}

// TestLiveSessions: an s3:// SOURCE's snapshot is listed once and every
// read of its rows is pinned to it, in a session that attaches the table's
// catalog with the profile's credentials, which are in no SQL; sorting
// spooled files needs none of that.
func TestLiveSessions(t *testing.T) {
	fakeS3(t, http.StatusOK, inventoryConfig("ENABLED", "ACTIVE", ""))
	bin, log := fakeDuckDB(t, `id,ms,current,parent,bytes\n9007199254740993,1794183803097,true,0,66932\n4,1794183803098,false,0,0\n`)
	out, rep, err := importInto(t, Options{Source: "s3://logs", Read: cli.S3Access{Profile: "p"}, DuckDB: bin}, openSource)
	if !errors.Is(err, importer.ErrDuckDB) || !strings.Contains(err.Error(), "the pinned read failed") || dataset.Committed(out) {
		t.Fatalf("%v; want the read's failure, nothing published", err)
	}
	if rep.Snapshot == nil || *rep.Snapshot != (SnapshotID{"9007199254740993", "2026-11-09T00:23:23.097Z"}) {
		t.Fatalf("snapshot %+v, want the current one", rep.Snapshot)
	}
	b, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	var reads, lists int
	for _, s := range strings.Split(string(b), "SESSION ")[1:] {
		env, sql, _ := strings.Cut(s, "\n")
		if strings.Contains(sql, "profilesecret") {
			t.Errorf("a credential in the SQL: %s", sql)
		}
		if !strings.Contains(sql, "ATTACH") {
			if strings.Contains(sql, "inventory-2") {
				t.Errorf("the table is read without its catalog: %s", sql)
			}
			continue
		}
		if env != "PROFILEKEY profilesecret []" {
			t.Errorf("a session's credentials %q, want the profile's", env)
		}
		if !strings.Contains(sql, importer.NoInstall+"LOAD httpfs;\nLOAD aws;\nLOAD iceberg;\nCREATE SECRET") {
			t.Errorf("setup: %s", sql)
		}
		if strings.Contains(sql, "iceberg_snapshots") {
			lists++
			continue
		}
		reads++
		if !strings.Contains(sql, `"inventory-2" AT (VERSION => 9007199254740993)`) {
			t.Errorf("a read is not pinned: %s", sql)
		}
	}
	if lists != 1 || reads != 3 { // the columns, the sample, the routing
		t.Errorf("%d listings of the snapshots and %d reads, want 1 and 3", lists, reads)
	}
	clean(t, out)
}

// TestHistoryRefused: an answer that is not the table's snapshots fails the
// import, never read as another history or an empty table.
func TestHistoryRefused(t *testing.T) {
	for name, history := range map[string]string{
		"a short record":     `id,ms\n5,1794183803097\n`,
		"a header alone":     `snapshot_id,ms,current,parent,bytes\n`,
		"no flag":            `id,ms,current,parent,bytes\n5,1794183803097,main,0,0\n`,
		"a record cut short": `id,ms,current,parent,bytes\n5,1794183803097\n`,
	} {
		t.Run(name, func(t *testing.T) {
			fakeS3(t, http.StatusOK, inventoryConfig("ENABLED", "ACTIVE", ""))
			bin, _ := fakeDuckDB(t, history)
			out, _, err := importInto(t, Options{Source: "s3://logs", DuckDB: bin}, openSource)
			if !errors.Is(err, importer.ErrDuckDB) || !strings.Contains(err.Error(), "the table's snapshots") || dataset.Committed(out) {
				t.Fatalf("%v; want ErrDuckDB of the table's snapshots", err)
			}
		})
	}
}

// TestUsage: a command line the kind cannot run is refused before
// anything is read.
func TestUsage(t *testing.T) {
	for _, c := range []struct {
		o    Options
		want string
	}{
		{Options{Source: "s3://logs/2026/"}, "want s3://logs alone"},
		{Options{Source: "s3://"}, "not an s3://bucket"},
		{Options{Source: "s3://user:secret@logs"}, "not a bucket name"},
		{Options{Source: "gs://logs"}, "want s3://BUCKET"},
		{Options{Source: "./table", Read: cli.S3Access{Region: "eu-west-1"}}, "--s3-region, --s3-profile and --s3-credentials-file"},
		{Options{Source: "./table", Snapshot: "latest"}, `--snapshot "latest"`},
		{Options{Source: "./table", Snapshot: "-1"}, `--snapshot "-1"`},
	} {
		_, _, err := importInto(t, c.o, func(context.Context, Options) (*table, error) { return nil, errors.New("the source was opened") })
		if !errors.As(err, new(importer.UsageError)) || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "secret") {
			t.Errorf("%q: %v; want a usage error: %s", c.o.Source, err, c.want)
		}
	}
	if _, err := (&Options{Source: "s3://logs/"}).check(); err != nil {
		t.Errorf("s3://logs/: %v", err)
	}
}
