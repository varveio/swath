// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package report

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

func TestFormatsCatalogAndDeepCopy(t *testing.T) {
	fs := Formats()
	wantNames := []string{
		reader.OriginS3Inventory,
		reader.OriginS3Metadata,
		reader.OriginGCSInsights,
		reader.OriginGCSInventory,
		reader.OriginHDFSImage,
		reader.OriginListing,
	}
	gotNames := make([]string, len(fs))
	for i, f := range fs {
		gotNames[i] = f.Name
		if !slices.IsSortedFunc(f.Options, func(a, b Option) int { return strings.Compare(a.Name, b.Name) }) {
			t.Errorf("%s: Options are not sorted by Name", f.Name)
		}
	}
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("Formats() = %v, want %v", gotNames, wantNames)
	}

	// Mutating the returned Format must not leak into subsequent calls.
	fs[0].Location.Schemes[0] = "mutated"
	fs[0].Options[0].Name = "mutated"
	fs[0].Tool.Name = "mutated"
	if opt, ok := fs[0].Option("mode"); ok {
		opt.Values[0] = "mutated"
	}

	fresh, ok := Lookup(reader.OriginS3Inventory)
	if !ok {
		t.Fatal("Lookup(s3-inventory) returned false")
	}
	if fresh.Location.Schemes[0] != "s3" {
		t.Errorf("Schemes mutated: %v", fresh.Location.Schemes)
	}
	if fresh.Options[0].Name != "all_versions" {
		t.Errorf("Options mutated: %s", fresh.Options[0].Name)
	}
	if fresh.Tool.Name != "duckdb" {
		t.Errorf("Tool mutated: %+v", fresh.Tool)
	}
	if opt, ok := fresh.Option("mode"); !ok || opt.Values[0] != "auto" {
		t.Errorf("mode option Values mutated: %+v", opt)
	}

	if _, ok := Lookup("unknown"); ok {
		t.Error("Lookup(unknown) = true, want false")
	}
}

func TestFormatMetadataContracts(t *testing.T) {
	cases := []struct {
		name            string
		targetProtocol  string
		schema          reader.SchemaID
		versionedSchema reader.SchemaID
		schemes         []string
		acceptsLocal    bool
		localOnly       bool
		toolReq         ToolRequirement
		toolName        string
	}{
		{
			name:            reader.OriginS3Inventory,
			targetProtocol:  "s3",
			schema:          reader.S3ObjectsV1,
			versionedSchema: reader.S3VersionsV1,
			schemes:         []string{"s3"},
			acceptsLocal:    true,
			localOnly:       false,
			toolReq:         ToolOptional,
			toolName:        "duckdb",
		},
		{
			name:            reader.OriginS3Metadata,
			targetProtocol:  "s3",
			schema:          reader.S3ObjectsV1,
			versionedSchema: reader.S3VersionsV1,
			schemes:         []string{"s3"},
			acceptsLocal:    true,
			localOnly:       false,
			toolReq:         ToolRequired,
			toolName:        "duckdb",
		},
		{
			name:            reader.OriginGCSInsights,
			targetProtocol:  "gcs",
			schema:          reader.GCSObjectsV1,
			versionedSchema: reader.GCSGenerationsV1,
			schemes:         []string{"bq"},
			acceptsLocal:    false,
			localOnly:       false,
			toolReq:         ToolOptional,
			toolName:        "duckdb",
		},
		{
			name:           reader.OriginGCSInventory,
			targetProtocol: "gcs",
			schema:         reader.GCSObjectsV1,
			schemes:        []string{"gs"},
			acceptsLocal:   true,
			localOnly:      false,
			toolReq:        ToolOptional,
			toolName:       "duckdb",
		},
		{
			name:           reader.OriginHDFSImage,
			targetProtocol: "hdfs",
			schema:         reader.HDFSEntriesV1,
			acceptsLocal:   true,
			localOnly:      true,
			toolReq:        ToolNone,
		},
		{
			name:           reader.OriginListing,
			targetProtocol: "",
			schema:         reader.ExternalV1,
			acceptsLocal:   true,
			localOnly:      true,
			toolReq:        ToolOptional,
			toolName:       "duckdb",
		},
	}

	for _, tc := range cases {
		f, ok := Lookup(tc.name)
		if !ok {
			t.Fatalf("missing format %s", tc.name)
		}
		if f.TargetProtocol != tc.targetProtocol {
			t.Errorf("%s: TargetProtocol = %q, want %q", tc.name, f.TargetProtocol, tc.targetProtocol)
		}
		if f.Schema != tc.schema {
			t.Errorf("%s: Schema = %q, want %q", tc.name, f.Schema, tc.schema)
		}
		if f.VersionedSchema != tc.versionedSchema {
			t.Errorf("%s: VersionedSchema = %q, want %q", tc.name, f.VersionedSchema, tc.versionedSchema)
		}
		if !slices.Equal(f.Location.Schemes, tc.schemes) {
			t.Errorf("%s: Schemes = %v, want %v", tc.name, f.Location.Schemes, tc.schemes)
		}
		if f.Location.AcceptsLocalPath != tc.acceptsLocal {
			t.Errorf("%s: AcceptsLocalPath = %v, want %v", tc.name, f.Location.AcceptsLocalPath, tc.acceptsLocal)
		}
		if f.Location.LocalOnly() != tc.localOnly {
			t.Errorf("%s: LocalOnly() = %v, want %v", tc.name, f.Location.LocalOnly(), tc.localOnly)
		}
		if f.Tool.Requirement != tc.toolReq || f.Tool.Name != tc.toolName {
			t.Errorf("%s: Tool = %+v, want name=%q req=%q", tc.name, f.Tool, tc.toolName, tc.toolReq)
		}
	}
}

func TestOptionSecurityClassifications(t *testing.T) {
	type expect struct {
		class           source.OptionClass
		required        bool
		destination     bool
		costs           bool
		writesStaging   bool
		enablesVersions bool
	}
	want := map[string]map[string]expect{
		reader.OriginS3Inventory: {
			"all_versions":        {class: source.ClassPlain, enablesVersions: true},
			"anonymous":           {class: source.ClassPlain},
			"ca_bundle":           {class: source.ClassLocal},
			"duckdb":              {class: source.ClassLocal},
			"endpoint_url":        {class: source.ClassEndpoint, destination: true},
			"mode":                {class: source.ClassPlain},
			"no_verify_ssl":       {class: source.ClassLocal},
			"s3_credentials_file": {class: source.ClassLocal, destination: true},
			"s3_dualstack":        {class: source.ClassPlain, destination: true},
			"s3_fips":             {class: source.ClassPlain, destination: true},
			"s3_path_style":       {class: source.ClassPlain, destination: true},
			"s3_requester_pays":   {class: source.ClassPlain, costs: true},
			"s3_profile":          {class: source.ClassCredentialRef, destination: true},
			"s3_region":           {class: source.ClassPlain, destination: true},
			"seed_from":           {class: source.ClassLocal},
		},
		reader.OriginS3Metadata: {
			"all_versions":        {class: source.ClassPlain, enablesVersions: true},
			"duckdb":              {class: source.ClassLocal},
			"s3_credentials_file": {class: source.ClassLocal, destination: true},
			"s3_profile":          {class: source.ClassCredentialRef, destination: true},
			"s3_region":           {class: source.ClassPlain, destination: true},
			"seed_from":           {class: source.ClassLocal},
			"snapshot":            {class: source.ClassPlain},
		},
		reader.OriginGCSInsights: {
			"all_versions":             {class: source.ClassPlain, enablesVersions: true},
			"bigquery_billing_project": {class: source.ClassPlain, costs: true},
			"bucket":                   {class: source.ClassPlain, required: true},
			"duckdb":                   {class: source.ClassLocal},
			"bigquery_endpoint_url":    {class: source.ClassLocal, destination: true},
			"gcs_credentials_file":     {class: source.ClassLocal},
			"location":                 {class: source.ClassPlain},
			"ca_bundle":                {class: source.ClassLocal},
			"no_verify_ssl":            {class: source.ClassLocal},
			"max_bytes_billed":         {class: source.ClassPlain, costs: true},
			"staging":                  {class: source.ClassPlain, destination: true, writesStaging: true},
		},
		reader.OriginGCSInventory: {
			"anonymous":            {class: source.ClassPlain},
			"ca_bundle":            {class: source.ClassLocal},
			"endpoint_url":         {class: source.ClassLocal, destination: true},
			"gcs_billing_project":  {class: source.ClassPlain, costs: true},
			"no_verify_ssl":        {class: source.ClassLocal},
			"duckdb":               {class: source.ClassLocal},
			"gcs_credentials_file": {class: source.ClassLocal},
			"mode":                 {class: source.ClassPlain},
			"seed_from":            {class: source.ClassLocal},
		},
		reader.OriginHDFSImage: {
			"hdfs_nameservice":  {class: source.ClassPlain, required: true},
			"hdfs_version_file": {class: source.ClassLocal},
		},
		reader.OriginListing: {
			"duckdb":     {class: source.ClassLocal},
			"listed_at":  {class: source.ClassPlain},
			"mode":       {class: source.ClassPlain},
			"partial":    {class: source.ClassPlain},
			"source_uri": {class: source.ClassPlain, required: true},
		},
	}

	for _, f := range Formats() {
		expected, ok := want[f.Name]
		if !ok {
			t.Fatalf("unexpected format %s in catalog", f.Name)
		}
		if len(f.Options) != len(expected) {
			t.Errorf("%s: got %d options, want %d", f.Name, len(f.Options), len(expected))
		}
		for _, opt := range f.Options {
			exp, ok := expected[opt.Name]
			if !ok {
				t.Errorf("%s: unexpected option %s", f.Name, opt.Name)
				continue
			}
			got := expect{
				class:           opt.Class,
				required:        opt.Required,
				destination:     opt.Destination,
				costs:           opt.Costs,
				writesStaging:   opt.WritesStaging,
				enablesVersions: opt.EnablesVersions,
			}
			if got != exp {
				t.Errorf("%s.%s: got %+v, want %+v", f.Name, opt.Name, got, exp)
			}
			if wantFlag := strings.ReplaceAll(opt.Name, "_", "-"); opt.Flag() != wantFlag {
				t.Errorf("%s.%s: Flag() = %q, want %q", f.Name, opt.Name, opt.Flag(), wantFlag)
			}
		}
	}
}

func TestValidatedIsPinned(t *testing.T) {
	cases := []struct {
		format  string
		source  string
		options map[string]string
		policy  ValidationPolicy
		want    bool
	}{
		{reader.OriginS3Inventory, "s3://inv/manifest.json", nil, ValidationPolicy{}, true},
		{reader.OriginGCSInventory, "gs://inv/report_manifest.json", nil, ValidationPolicy{}, true},
		{reader.OriginHDFSImage, "/tmp/fsimage", map[string]string{"hdfs_nameservice": "ns1"}, ValidationPolicy{AllowLocal: true}, true},
		{reader.OriginListing, "/tmp/list.parquet", map[string]string{"source_uri": "https://example.org/pub/"}, ValidationPolicy{AllowLocal: true}, true},
		{reader.OriginS3Metadata, "s3://logs", nil, ValidationPolicy{}, false},
		{reader.OriginS3Metadata, "s3://logs/", nil, ValidationPolicy{}, false},
		{reader.OriginS3Metadata, "s3://logs", map[string]string{"snapshot": "12345"}, ValidationPolicy{}, true},
		{reader.OriginGCSInsights, "bq://my-project.my_insights", map[string]string{"bucket": "logs"}, ValidationPolicy{}, false},
	}
	for _, tc := range cases {
		v, err := Validate(tc.format, tc.source, tc.options, tc.policy)
		if err != nil {
			t.Fatalf("Validate(%s, %s): %v", tc.format, tc.source, err)
		}
		if got := v.IsPinned(); got != tc.want {
			t.Errorf("%s.IsPinned() = %v, want %v", tc.format, got, tc.want)
		}
	}
	if (Validated{}).IsPinned() {
		t.Error("zero Validated.IsPinned = true, want false")
	}
}

func TestValidateSuccessAndSchema(t *testing.T) {
	// Default (fail-closed) policy allows safe remote requests.
	v, err := Validate(reader.OriginS3Inventory, "s3://inv-bucket/daily/manifest.json", map[string]string{
		"s3_region": "us-east-1",
		"mode":      "stream",
		"anonymous": "true",
	}, ValidationPolicy{})
	if err != nil {
		t.Fatalf("Validate s3-inventory remote: %v", err)
	}
	if v.Local || v.Schema() != reader.S3ObjectsV1 || !v.IsPinned() {
		t.Errorf("unexpected validated state: %+v", v)
	}

	// BigQuery domain-scoped project IDs are accepted under default policy.
	v, err = Validate(reader.OriginGCSInsights, "bq://example.com:my-proj.my_insights", map[string]string{
		"bucket":                   "logs",
		"bigquery_billing_project": "billing-proj",
		"max_bytes_billed":         "10GiB",
		"location":                 "US",
	}, ValidationPolicy{})
	if err != nil {
		t.Fatalf("Validate gcs-insights domain-scoped: %v", err)
	}
	if v.Local || v.Schema() != reader.GCSObjectsV1 || v.IsPinned() {
		t.Errorf("unexpected validated state: %+v", v)
	}

	// Versioned output switches Schema() when AllowAllVersions is enabled.
	v, err = Validate(reader.OriginS3Metadata, "s3://logs", map[string]string{
		"all_versions": "true",
		"snapshot":     "42",
	}, ValidationPolicy{AllowAllVersions: true})
	if err != nil {
		t.Fatalf("Validate s3-metadata versioned: %v", err)
	}
	if v.Schema() != reader.S3VersionsV1 || !v.IsPinned() {
		t.Errorf("unexpected s3-metadata validated state: schema=%s pinned=%v", v.Schema(), v.IsPinned())
	}

	// Local paths succeed when AllowLocal is enabled (and fail for gcs-insights).
	inOpts := map[string]string{"hdfs_nameservice": "analytics", "hdfs_version_file": "/data/VERSION"}
	v, err = Validate(reader.OriginHDFSImage, "/data/fsimage_00001", inOpts, ValidationPolicy{AllowLocal: true})
	if err != nil {
		t.Fatalf("Validate hdfs-fsimage local: %v", err)
	}
	if !v.Local || v.Schema() != reader.HDFSEntriesV1 {
		t.Errorf("unexpected hdfs validated state: %+v", v)
	}
	// Mutating input map does not mutate Validated.Options.
	inOpts["hdfs_nameservice"] = "mutated"
	if v.Options["hdfs_nameservice"] != "analytics" {
		t.Errorf("Validated.Options aliased caller map")
	}

	// Literal '%' in S3/GCS keys, percent-encoded listing source_uri, and bare/single-slash staging prefixes are accepted.
	if _, err := Validate(reader.OriginS3Inventory, "s3://reports/100%/manifest.json", nil, ValidationPolicy{}); err != nil {
		t.Errorf("Validate s3-inventory with literal %% failed: %v", err)
	}
	if _, err := Validate(reader.OriginGCSInventory, "gs://my-bkt/100%/manifest.json", nil, ValidationPolicy{}); err != nil {
		t.Errorf("Validate gcs-inventory with literal %% failed: %v", err)
	}
	if _, err := Validate(reader.OriginListing, "/tmp/list.parquet", map[string]string{
		"source_uri": "https://example.org/100%25/",
	}, ValidationPolicy{AllowLocal: true}); err != nil {
		t.Errorf("Validate listing with percent-encoded source_uri failed: %v", err)
	}
	for _, staging := range []string{"gs://stage-bkt", "gs://stage-bkt/", "gs://stage-bkt/100%/tmp/"} {
		if _, err := Validate(reader.OriginGCSInsights, "bq://my-project.my_ds", map[string]string{
			"bucket":  "logs",
			"staging": staging,
		}, ValidationPolicy{AllowStaging: true}); err != nil {
			t.Errorf("Validate gcs-insights with staging=%q failed: %v", staging, err)
		}
	}
}

func TestValidatePolicyRefusals(t *testing.T) {
	cases := []struct {
		name    string
		format  string
		source  string
		options map[string]string
		policy  ValidationPolicy
		wantOpt string
		wantSub string
	}{
		{
			name:    "local source refused by default",
			format:  reader.OriginS3Inventory,
			source:  "/tmp/manifest.json",
			wantSub: "local path",
		},
		{
			name:    "hdfs local-only source refused by default",
			format:  reader.OriginHDFSImage,
			source:  "/tmp/fsimage",
			options: map[string]string{"hdfs_nameservice": "ns1"},
			wantSub: "local path",
		},
		{
			name:    "listing local-only source refused by default",
			format:  reader.OriginListing,
			source:  "/tmp/list.parquet",
			options: map[string]string{"source_uri": "https://example.org/pub/"},
			wantSub: "local path",
		},
		{
			name:    "gcs-insights rejects local path even with AllowLocal",
			format:  reader.OriginGCSInsights,
			source:  "/tmp/insights",
			options: map[string]string{"bucket": "logs"},
			policy:  ValidationPolicy{AllowLocal: true},
			wantSub: "does not accept local paths",
		},
		{
			name:    "duckdb refused without AllowLocal",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"duckdb": "/usr/bin/duckdb"},
			wantOpt: "duckdb",
			wantSub: "local option",
		},
		{
			name:    "seed_from refused without AllowLocal",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"seed_from": "/tmp/prev"},
			wantOpt: "seed_from",
			wantSub: "local option",
		},
		{
			name:    "gcs_credentials_file refused without AllowLocal",
			format:  reader.OriginGCSInventory,
			source:  "gs://bkt/report_manifest.json",
			options: map[string]string{"gcs_credentials_file": "/etc/gcp.json"},
			wantOpt: "gcs_credentials_file",
			wantSub: "local option",
		},
		{
			name:    "hdfs_version_file refused without AllowLocal",
			format:  reader.OriginHDFSImage,
			source:  "/tmp/fsimage",
			options: map[string]string{"hdfs_nameservice": "ns1", "hdfs_version_file": "/tmp/VERSION"},
			wantSub: "local path",
		},
		{
			name:    "gcs-insights bigquery_endpoint_url is ClassLocal, NOT allowed by AllowEndpointOverride alone",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "bigquery_endpoint_url": "https://private.example/bigquery/v2/"},
			policy:  ValidationPolicy{AllowEndpointOverride: true},
			wantOpt: "bigquery_endpoint_url",
			wantSub: "local option",
		},
		{
			name:    "s3-inventory endpoint_url is ClassEndpoint, NOT allowed by AllowLocal alone",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"endpoint_url": "https://s3.example.com"},
			policy:  ValidationPolicy{AllowLocal: true},
			wantOpt: "endpoint_url",
			wantSub: "endpoint override",
		},
		{
			name:    "s3_profile refused without AllowCredentialRef",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"s3_profile": "prod"},
			policy:  ValidationPolicy{AllowLocal: true, AllowEndpointOverride: true},
			wantOpt: "s3_profile",
			wantSub: "credential reference",
		},
		{
			name:    "s3-metadata s3_profile refused without AllowCredentialRef",
			format:  reader.OriginS3Metadata,
			source:  "s3://logs",
			options: map[string]string{"s3_profile": "prod"},
			wantOpt: "s3_profile",
			wantSub: "credential reference",
		},
		{
			name:    "gcs-insights staging refused without AllowStaging",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "staging": "gs://stage-bkt/prefix"},
			policy:  ValidationPolicy{AllowLocal: true, AllowEndpointOverride: true},
			wantOpt: "staging",
			wantSub: "staging destination",
		},
		{
			name:    "all_versions true refused without AllowAllVersions",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"all_versions": "true"},
			wantOpt: "all_versions",
			wantSub: "versioned output",
		},
		{
			name:    "gcs-insights all_versions true refused without AllowAllVersions",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "all_versions": "true"},
			wantOpt: "all_versions",
			wantSub: "versioned output",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Validate(tc.format, tc.source, tc.options, tc.policy)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("err %v does not match listing.ErrInvalidRequest", err)
			}
			if tc.wantOpt != "" {
				var oe *OptionError
				if !errors.As(err, &oe) || oe.Option != tc.wantOpt {
					t.Errorf("err = %v, want *OptionError for %q", err, tc.wantOpt)
				}
			}
			if tc.wantSub != "" && !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("err %q does not contain %q", err.Error(), tc.wantSub)
			}
		})
	}

	// Verify enabling each corresponding policy flag allows the option.
	if _, err := Validate(reader.OriginS3Inventory, "s3://b/manifest.json", map[string]string{
		"endpoint_url": "https://s3.example.com",
		"s3_profile":   "prod",
		"all_versions": "true",
		"duckdb":       "/usr/bin/duckdb",
	}, ValidationPolicy{
		AllowLocal:            true,
		AllowAllVersions:      true,
		AllowEndpointOverride: true,
		AllowCredentialRef:    true,
	}); err != nil {
		t.Fatalf("expected allowed s3-inventory with full policy, got %v", err)
	}

	if _, err := Validate(reader.OriginGCSInsights, "bq://my-project.my_ds", map[string]string{
		"bucket":                "logs",
		"bigquery_endpoint_url": "https://private.example/bigquery/v2/",
		"staging":               "gs://stage-bkt/tmp",
		"all_versions":          "true",
	}, ValidationPolicy{
		AllowLocal:       true,
		AllowAllVersions: true,
		AllowStaging:     true,
	}); err != nil {
		t.Fatalf("expected allowed gcs-insights with full policy, got %v", err)
	}
}

func TestValidateRemoteGrammarStructuredOptionsAndRedaction(t *testing.T) {
	fullPolicy := ValidationPolicy{
		AllowLocal:            true,
		AllowAllVersions:      true,
		AllowEndpointOverride: true,
		AllowCredentialRef:    true,
		AllowStaging:          true,
	}

	cases := []struct {
		name    string
		format  string
		source  string
		options map[string]string
		policy  ValidationPolicy
		wantOpt string
		wantErr string
		noLeak  string
	}{
		{
			name:   "unknown format does not echo identifier-shaped secret",
			format: "ghp_SECRET123",
			source: "s3://b/m.json",
			noLeak: "ghp_SECRET123",
		},
		{
			name:   "unknown credential-bearing format does not leak",
			format: "https://user:FORMATSECRET@example.org",
			source: "s3://b/m.json",
			noLeak: "FORMATSECRET",
		},
		{
			name:    "unknown option key does not echo identifier-shaped secret",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"ghp_SECRET123": "v"},
			noLeak:  "ghp_SECRET123",
		},
		{
			name:    "unknown credential-bearing option key does not leak",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"https://user:KEYSECRET@example.org": "v"},
			noLeak:  "KEYSECRET",
		},
		{
			name:    "empty source",
			format:  reader.OriginS3Inventory,
			source:  "   ",
			policy:  fullPolicy,
			wantErr: "source is required",
		},
		{
			name:   "source with NUL",
			format: reader.OriginS3Inventory,
			source: "/tmp/a\x00b",
			policy: fullPolicy,
		},
		{
			name:    "remote URI on local-only format",
			format:  reader.OriginHDFSImage,
			source:  "hdfs://user:topsecret@ns1/fsimage",
			options: map[string]string{"hdfs_nameservice": "ns1"},
			policy:  fullPolicy,
			noLeak:  "topsecret",
		},
		{
			name:   "wrong scheme on remote format",
			format: reader.OriginS3Inventory,
			source: "gs://user:topsecret@b/manifest.json",
			noLeak: "topsecret",
		},
		{
			name:   "source URI with userinfo",
			format: reader.OriginS3Inventory,
			source: "s3://akid:supersecret@b/manifest.json",
			noLeak: "supersecret",
		},
		{
			name:   "source URI with query",
			format: reader.OriginS3Inventory,
			source: "s3://b/manifest.json?X-Amz-Signature=deadbeefsecret",
			noLeak: "deadbeefsecret",
		},
		{
			name:   "source URI with fragment",
			format: reader.OriginGCSInventory,
			source: "gs://bkt/manifest.json#fragsecret",
			noLeak: "fragsecret",
		},
		{
			name:   "gs URI with invalid bucket characters",
			format: reader.OriginGCSInventory,
			source: "gs://BAD!/manifest.json",
		},
		{
			name:   "s3 URI with invalid bucket characters",
			format: reader.OriginS3Inventory,
			source: "s3://BAD!/manifest.json",
		},
		{
			name:   "s3 URI with empty host and port",
			format: reader.OriginS3Inventory,
			source: "s3://:443/manifest.json",
		},
		{
			name:   "s3 URI with explicit port",
			format: reader.OriginS3Inventory,
			source: "s3://bucket:443/manifest.json",
		},
		{
			name:   "s3-metadata rejects non-empty path",
			format: reader.OriginS3Metadata,
			source: "s3://bucket/path",
		},
		{
			name:   "gcs-inventory rejects empty manifest path",
			format: reader.OriginGCSInventory,
			source: "gs://bucket/",
		},
		{
			name:   "gcs-inventory rejects bare bucket",
			format: reader.OriginGCSInventory,
			source: "gs://bucket",
		},
		{
			name:    "bq URI dot only",
			format:  reader.OriginGCSInsights,
			source:  "bq://.",
			options: map[string]string{"bucket": "logs"},
		},
		{
			name:    "bq URI missing dataset",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.",
			options: map[string]string{"bucket": "logs"},
		},
		{
			name:    "bq URI missing project",
			format:  reader.OriginGCSInsights,
			source:  "bq://.my_dataset",
			options: map[string]string{"bucket": "logs"},
		},
		{
			name:    "bq URI invalid dataset hyphen",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.bad-name",
			options: map[string]string{"bucket": "logs"},
		},
		{
			name:    "bq URI trailing slash",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_dataset/",
			options: map[string]string{"bucket": "logs"},
		},
		{
			name:    "bq URI with userinfo",
			format:  reader.OriginGCSInsights,
			source:  "bq://user:secretpass@my-project.my_ds",
			options: map[string]string{"bucket": "logs"},
			noLeak:  "secretpass",
		},
		{
			name:    "bq URI with query",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds?token=secretquery",
			options: map[string]string{"bucket": "logs"},
			noLeak:  "secretquery",
		},
		{
			name:   "empty remote host",
			format: reader.OriginS3Inventory,
			source: "s3:///manifest.json",
		},
		{
			name:    "unknown option",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"does_not_exist": "val"},
			noLeak:  "does_not_exist",
		},
		{
			name:    "runner-owned output rejected",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"output": "/tmp/out"},
		},
		{
			name:    "runner-owned work_dir rejected",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"work_dir": "/tmp/work"},
		},
		{
			name:    "runner-owned scratch rejected",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"scratch": "/tmp/work"},
		},
		{
			name:    "runner-owned prefix rejected",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"prefix": "logs/"},
		},
		{
			name:    "empty option value rejected",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"s3_region": ""},
			wantOpt: "s3_region",
		},
		{
			name:    "invalid bool value",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"anonymous": "yes"},
			wantOpt: "anonymous",
		},
		{
			name:    "invalid enum value",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"mode": "turbo"},
			wantOpt: "mode",
		},
		{
			name:    "missing required bucket for gcs-insights",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			wantOpt: "bucket",
		},
		{
			name:    "missing required hdfs_nameservice",
			format:  reader.OriginHDFSImage,
			source:  "/tmp/fsimage",
			policy:  fullPolicy,
			wantOpt: "hdfs_nameservice",
		},
		{
			name:    "missing required source_uri for listing",
			format:  reader.OriginListing,
			source:  "/tmp/list.parquet",
			policy:  fullPolicy,
			wantOpt: "source_uri",
		},
		// Structured plain option validators with secret redaction checks.
		{
			name:    "invalid snapshot does not leak secret",
			format:  reader.OriginS3Metadata,
			source:  "s3://logs",
			options: map[string]string{"snapshot": "https://user:SNAPSECRET@example.org"},
			wantOpt: "snapshot",
			noLeak:  "SNAPSECRET",
		},
		{
			name:    "zero snapshot rejected",
			format:  reader.OriginS3Metadata,
			source:  "s3://logs",
			options: map[string]string{"snapshot": "0"},
			wantOpt: "snapshot",
		},
		{
			name:    "invalid bigquery_billing_project does not leak secret",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "bigquery_billing_project": "https://user:BILLSECRET@example.org"},
			wantOpt: "bigquery_billing_project",
			noLeak:  "BILLSECRET",
		},
		{
			name:    "invalid location does not leak secret",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "location": "https://user:LOCSECRET@example.org"},
			wantOpt: "location",
			noLeak:  "LOCSECRET",
		},
		{
			name:    "invalid s3_region does not leak secret",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"s3_region": "https://user:REGSECRET@example.org"},
			wantOpt: "s3_region",
			noLeak:  "REGSECRET",
		},
		{
			name:    "invalid bucket does not leak secret",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "gs://user:BKTSECRET@logs"},
			wantOpt: "bucket",
			noLeak:  "BKTSECRET",
		},
		{
			name:    "invalid hdfs_nameservice does not leak secret",
			format:  reader.OriginHDFSImage,
			source:  "/tmp/fsimage",
			options: map[string]string{"hdfs_nameservice": "hdfs://user:NSSECRET@ns1/path"},
			policy:  fullPolicy,
			wantOpt: "hdfs_nameservice",
			noLeak:  "NSSECRET",
		},
		{
			name:    "invalid listed_at does not leak secret",
			format:  reader.OriginListing,
			source:  "/tmp/list.parquet",
			options: map[string]string{"source_uri": "https://example.org/pub/", "listed_at": "SECRET-NOT-TIME"},
			policy:  fullPolicy,
			wantOpt: "listed_at",
			noLeak:  "SECRET-NOT-TIME",
		},
		{
			name:    "out-of-range listed_at rejected",
			format:  reader.OriginListing,
			source:  "/tmp/list.parquet",
			options: map[string]string{"source_uri": "https://example.org/pub/", "listed_at": "1969-12-31T23:59:59Z"},
			policy:  fullPolicy,
			wantOpt: "listed_at",
		},
		{
			name:    "zero max_bytes_billed rejected",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "max_bytes_billed": "0"},
			wantOpt: "max_bytes_billed",
		},
		{
			name:    "invalid max_bytes_billed does not leak secret",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "max_bytes_billed": "SECRETBYTES"},
			wantOpt: "max_bytes_billed",
			noLeak:  "SECRETBYTES",
		},
		{
			name:    "endpoint_url with credentials does not leak",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"endpoint_url": "https://user:secretpw@s3.example.com"},
			policy:  fullPolicy,
			wantOpt: "endpoint_url",
			noLeak:  "secretpw",
		},
		{
			name:    "source_uri with credentials does not leak",
			format:  reader.OriginListing,
			source:  "/tmp/list.parquet",
			options: map[string]string{"source_uri": "https://user:secretpw@example.org/pub/"},
			policy:  fullPolicy,
			wantOpt: "source_uri",
			noLeak:  "secretpw",
		},
		{
			name:    "staging with query does not leak",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "staging": "gs://bkt/p?token=secretstag"},
			policy:  fullPolicy,
			wantOpt: "staging",
			noLeak:  "secretstag",
		},
		{
			name:    "staging with wildcard rejected",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "staging": "gs://bkt/dir/*/part"},
			policy:  fullPolicy,
			wantOpt: "staging",
		},
		{
			name:    "staging double slash rejected",
			format:  reader.OriginGCSInsights,
			source:  "bq://my-project.my_ds",
			options: map[string]string{"bucket": "logs", "staging": "gs://bkt//"},
			policy:  fullPolicy,
			wantOpt: "staging",
		},
		{
			name:    "source_uri rejects swath-listed s3 scheme",
			format:  reader.OriginListing,
			source:  "/tmp/list.parquet",
			options: map[string]string{"source_uri": "s3://logs/"},
			policy:  fullPolicy,
			wantOpt: "source_uri",
		},
		{
			name:    "source_uri rejects swath-listed scheme case-insensitively",
			format:  reader.OriginListing,
			source:  "/tmp/list.parquet",
			options: map[string]string{"source_uri": "GS://logs/"},
			policy:  fullPolicy,
			wantOpt: "source_uri",
		},
		{
			name:    "anonymous=true with s3_profile rejected",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"anonymous": "true", "s3_profile": "prod"},
			policy:  fullPolicy,
			wantOpt: "anonymous",
		},
		{
			name:    "mode=stream with seed_from rejected on s3-inventory",
			format:  reader.OriginS3Inventory,
			source:  "s3://b/manifest.json",
			options: map[string]string{"mode": "stream", "seed_from": "/tmp/prev"},
			policy:  fullPolicy,
			wantOpt: "seed_from",
		},
		{
			name:    "mode=stream with seed_from rejected on gcs-inventory",
			format:  reader.OriginGCSInventory,
			source:  "gs://bkt/manifest.json",
			options: map[string]string{"mode": "stream", "seed_from": "/tmp/prev"},
			policy:  fullPolicy,
			wantOpt: "seed_from",
		},
		{
			name:    "local s3-inventory with s3_region rejected",
			format:  reader.OriginS3Inventory,
			source:  "/tmp/manifest.json",
			options: map[string]string{"s3_region": "us-east-1"},
			policy:  fullPolicy,
			wantOpt: "s3_region",
		},
		{
			name:    "local s3-inventory with s3_profile rejected",
			format:  reader.OriginS3Inventory,
			source:  "/tmp/manifest.json",
			options: map[string]string{"s3_profile": "prod"},
			policy:  fullPolicy,
			wantOpt: "s3_profile",
		},
		{
			name:    "local s3-metadata with s3_region rejected",
			format:  reader.OriginS3Metadata,
			source:  "/tmp/table",
			options: map[string]string{"s3_region": "us-east-1"},
			policy:  fullPolicy,
			wantOpt: "s3_region",
		},
		{
			name:    "local s3-metadata with s3_profile rejected",
			format:  reader.OriginS3Metadata,
			source:  "/tmp/table",
			options: map[string]string{"s3_profile": "prod"},
			policy:  fullPolicy,
			wantOpt: "s3_profile",
		},
		{
			name:    "local gcs-inventory with gcs_credentials_file rejected",
			format:  reader.OriginGCSInventory,
			source:  "/tmp/report_manifest.json",
			options: map[string]string{"gcs_credentials_file": "/tmp/creds.json"},
			policy:  fullPolicy,
			wantOpt: "gcs_credentials_file",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Validate(tc.format, tc.source, tc.options, tc.policy)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("err %v does not match listing.ErrInvalidRequest", err)
			}
			if tc.wantOpt != "" {
				var oe *OptionError
				if !errors.As(err, &oe) || oe.Option != tc.wantOpt {
					t.Errorf("err = %v, want *OptionError for %q", err, tc.wantOpt)
				}
			}
			if tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("err = %v, want it to say %q", err, tc.wantErr)
			}
			if tc.noLeak != "" && strings.Contains(err.Error(), tc.noLeak) {
				t.Errorf("err %q leaked sensitive text %q", err.Error(), tc.noLeak)
			}
		})
	}
}

// TestValidateStoreOptions: the options of how a store is reached are refused
// with a local source, and where they contradict each other, as the command
// refuses their flags.
func TestValidateStoreOptions(t *testing.T) {
	all := ValidationPolicy{AllowLocal: true, AllowEndpointOverride: true, AllowCredentialRef: true}
	for _, c := range []struct {
		format, src string
		options     map[string]string
		bad         string // the option refused; "" for none
	}{
		{"s3-inventory", "s3://b/m", map[string]string{"s3_fips": "true", "s3_dualstack": "false", "ca_bundle": "/ca.pem", "s3_credentials_file": "/c"}, ""},
		{"s3-inventory", "s3://b/m", map[string]string{"s3_fips": "true", "endpoint_url": "https://s3.example"}, "s3_fips"},
		{"s3-inventory", "s3://b/m", map[string]string{"anonymous": "true", "s3_credentials_file": "/c"}, "anonymous"},
		{"s3-inventory", "S3://My_Bkt/a%2Bb/manifest.json", nil, ""}, // as swath list reads an address
		{"gcs-inventory", "gs://bkt/m", map[string]string{"anonymous": "true", "endpoint_url": "http://localhost:4443/storage/v1/"}, ""},
		{"gcs-inventory", "gs://bkt/m", map[string]string{"anonymous": "true", "gcs_credentials_file": "/c"}, "anonymous"},
		{"gcs-inventory", "./m", map[string]string{"gcs_billing_project": "proj-1"}, "gcs_billing_project"},
		{"s3-inventory", "./m", map[string]string{"ca_bundle": "/ca.pem"}, "ca_bundle"},
		{"s3-inventory", "./m", map[string]string{"anonymous": "false"}, ""},
		{"s3-inventory", "./m", map[string]string{"anonymous": "false", "no_verify_ssl": "false", "s3_fips": "false", "s3_dualstack": "false", "s3_path_style": "false", "s3_requester_pays": "false"}, ""},
		{"s3-inventory", "./m", map[string]string{"s3_fips": "true"}, "s3_fips"},
		{"s3-metadata", "./t", map[string]string{"s3_credentials_file": "/c"}, "s3_credentials_file"},
		{"s3-metadata", "./t", map[string]string{"s3_profile": "false"}, "s3_profile"},
		{"listing", "./l", map[string]string{"source_uri": "https://example.org/", "listed_at": "2026-12-01"}, ""},
	} {
		_, err := Validate(c.format, c.src, c.options, all)
		var oe *OptionError
		if c.bad == "" && err != nil || c.bad != "" && (!errors.As(err, &oe) || oe.Option != c.bad) {
			t.Errorf("%s %s %v: %v, want %q refused", c.format, c.src, c.options, err, c.bad)
		}
	}
}
