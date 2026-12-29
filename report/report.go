// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package report describes the native inventory report formats that swath import
// converts into Swath datasets, together with their accepted source locations,
// option schemas, security classifications, external tool requirements, and
// fail-closed policy validation.
//
// It links no cloud SDK, flag parser, or importer implementation so host
// programs can inspect formats and validate untrusted requests before invoking
// command.Import.
//
// The package is experimental: its API may change in any release.
package report

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// ToolRequirement reports whether converting a report format needs an external
// command-line tool.
type ToolRequirement string

const (
	// ToolNone means the format never invokes an external command-line tool.
	ToolNone ToolRequirement = "none"
	// ToolOptional means the format invokes the tool only under some inputs or
	// options (such as ORC files, staging exports, or range sorting).
	ToolOptional ToolRequirement = "optional"
	// ToolRequired means every conversion of this format requires the tool.
	ToolRequired ToolRequirement = "required"
)

// ExternalTool describes an external command-line tool that a format may or
// must invoke during conversion.
type ExternalTool struct {
	Name        string
	Requirement ToolRequirement
	Note        string
}

// LocationSpec describes what forms of source location a format accepts.
type LocationSpec struct {
	// Schemes are the remote URI schemes the format accepts (without "://"),
	// such as "s3", "gs", or "bq". Empty for local-only formats.
	Schemes []string
	// AcceptsLocalPath reports whether the format accepts a local filesystem path.
	AcceptsLocalPath bool
	Label            string
	Placeholder      string
	Help             string
}

// LocalOnly reports whether the format accepts only local filesystem paths.
func (l LocationSpec) LocalOnly() bool {
	return l.AcceptsLocalPath && len(l.Schemes) == 0
}

// Option describes one format-specific option of a report format.
type Option struct {
	// Name is the stable snake_case option name (for example, "s3_region" or
	// "max_bytes_billed").
	Name string
	// Flag is the exact swath import CLI flag name without the leading "--"
	// (for example, "s3-region" or "max-bytes-billed").
	Flag string
	Type source.OptionType
	// Values are the accepted values of an OptionEnum, with the default first.
	Values []string
	// Default is the CLI flag's default value as a user would type it, or "".
	Default string
	Label   string
	Help    string
	Class   source.OptionClass
	// Required reports whether the option must be given for every import of
	// this format.
	Required bool
	// Destination reports that giving the option can change the remote host or
	// destination that requests are sent to.
	Destination bool
	// Costs reports that giving the option can direct or cap cloud query or
	// request billing charges.
	Costs bool
	// WritesDestination reports that giving the option causes the import to
	// write temporary files to a remote destination (such as BigQuery staging
	// exports to GCS).
	WritesDestination bool
	// VersionedOnly reports that enabling the option switches output to the
	// format's versioned schema rather than current objects.
	VersionedOnly bool
}

// Format describes one native report format supported by swath import.
type Format struct {
	// Name is the swath import kind name and manifest origin kind
	// (reader.Origin*).
	Name    string
	Label   string
	Summary string
	// TargetProtocol is the Swath source protocol name ("s3", "gcs", "hdfs")
	// whose store the report describes, or "" for external listings ("listing").
	TargetProtocol string
	// Schema is the dataset schema written for current/non-versioned imports.
	Schema reader.SchemaID
	// VersionedSchema is the dataset schema written when all_versions is true,
	// or "" for formats that do not support versioned output.
	VersionedSchema reader.SchemaID
	Location        LocationSpec
	// Options are the format's own options, sorted by Name.
	Options []Option
	// ExternalTool describes any external CLI tool the format may or must use,
	// or nil when the format uses none (ToolNone).
	ExternalTool *ExternalTool
}

// ToolRequirement returns the format's external tool requirement (ToolNone when
// ExternalTool is nil).
func (f Format) ToolRequirement() ToolRequirement {
	if f.ExternalTool == nil {
		return ToolNone
	}
	return f.ExternalTool.Requirement
}

// IsPinned reports whether an import of f with options reads a fixed,
// already-materialized point-in-time report or snapshot rather than a live
// moving view.
//
// It returns true for s3-inventory, gcs-inventory, hdfs-fsimage, and listing;
// true for s3-metadata if and only if options["snapshot"] is non-empty; and
// false for gcs-insights (and any unknown format).
func (f Format) IsPinned(options map[string]string) bool {
	switch f.Name {
	case reader.OriginS3Inventory, reader.OriginGCSInventory, reader.OriginHDFSImage, reader.OriginListing:
		return true
	case reader.OriginS3Metadata:
		return options["snapshot"] != ""
	case reader.OriginGCSInsights:
		return false
	default:
		return false
	}
}

// Option returns a copy of the named option on f, or false if f has no option
// with that Name.
func (f Format) Option(name string) (Option, bool) {
	i := slices.IndexFunc(f.Options, func(o Option) bool { return o.Name == name })
	if i < 0 {
		return Option{}, false
	}
	o := f.Options[i]
	o.Values = slices.Clone(o.Values)
	return o, true
}

func cloneFormat(f Format) Format {
	out := f
	out.Location.Schemes = slices.Clone(f.Location.Schemes)
	if len(f.Options) > 0 {
		out.Options = make([]Option, len(f.Options))
		for i, o := range f.Options {
			o.Values = slices.Clone(o.Values)
			out.Options[i] = o
		}
	}
	if f.ExternalTool != nil {
		tool := *f.ExternalTool
		out.ExternalTool = &tool
	}
	return out
}

// Formats returns all report formats supported by swath import in a
// deterministic order. The caller owns the returned deep copy.
func Formats() []Format {
	out := make([]Format, len(formats))
	for i, f := range formats {
		out[i] = cloneFormat(f)
	}
	return out
}

// Lookup returns a deep copy of the report format with the given Name, or false
// if no such format exists.
func Lookup(name string) (Format, bool) {
	i := slices.IndexFunc(formats, func(f Format) bool { return f.Name == name })
	if i < 0 {
		return Format{}, false
	}
	return cloneFormat(formats[i]), true
}

// ValidationPolicy controls which privileged sources and options Validate
// permits. Its zero value is fail-closed: local paths, local options, versioned
// outputs, endpoint overrides, credential references, and staging writes are
// all refused unless explicitly enabled.
type ValidationPolicy struct {
	// AllowLocal allows local filesystem source paths and ClassLocal options
	// (duckdb, seed_from, gcs_credentials_file, hdfs_version_file, and
	// gcs-insights endpoint_url).
	AllowLocal bool
	// AllowAllVersions allows enabling VersionedOnly options (all_versions=true).
	AllowAllVersions bool
	// AllowEndpointOverride allows ClassEndpoint options (s3-inventory endpoint_url).
	AllowEndpointOverride bool
	// AllowCredentialRef allows ClassCredentialRef options (s3_profile).
	AllowCredentialRef bool
	// AllowStaging allows WritesDestination options (gcs-insights staging).
	AllowStaging bool
}

// OptionError is Validate's refusal of a single option. It matches
// listing.ErrInvalidRequest with errors.Is and never quotes secret values or
// raw credential-bearing URLs.
type OptionError struct {
	Option string
	Err    error
}

func (e *OptionError) Error() string {
	if e.Option == "" {
		return e.Err.Error()
	}
	return "option " + e.Option + ": " + e.Err.Error()
}

// Unwrap returns listing.ErrInvalidRequest and the underlying cause.
func (e *OptionError) Unwrap() []error {
	return []error{listing.ErrInvalidRequest, e.Err}
}

// Validated is a report import request checked by Validate.
type Validated struct {
	Format  Format
	Source  string
	Local   bool
	Options map[string]string
}

// Schema returns the dataset schema that this validated request will produce.
func (v Validated) Schema() reader.SchemaID {
	if v.Options["all_versions"] == "true" && v.Format.VersionedSchema != "" {
		return v.Format.VersionedSchema
	}
	return v.Format.Schema
}

// IsPinned reports whether this validated request reads a pinned report or
// snapshot.
func (v Validated) IsPinned() bool {
	return v.Format.IsPinned(v.Options)
}

// runnerOwnedOptions are common/runner-owned flags that callers must never
// supply through format options (checked in both snake_case and kebab-case).
var runnerOwnedOptions = map[string]bool{
	"output":                      true,
	"overwrite":                   true,
	"prefix":                      true,
	"work_dir":                    true,
	"work-dir":                    true,
	"scratch":                     true,
	"report":                      true,
	"workers":                     true,
	"part_size":                   true,
	"part-size":                   true,
	"output_gcs_credentials_file": true,
	"output-gcs-credentials-file": true,
	"output_s3_region":            true,
	"output-s3-region":            true,
	"output_s3_profile":           true,
	"output-s3-profile":           true,
	"output_azure_sas_token":      true,
	"output-azure-sas-token":      true,
	"output_endpoint_url":         true,
	"output-endpoint-url":         true,
	"verbose":                     true,
	"quiet":                       true,
	"color":                       true,
	"log_format":                  true,
	"log-format":                  true,
}

// Validate checks formatName, src, and options against the format catalog and
// policy without accessing the filesystem, environment, or network.
//
// Errors returned by Validate match listing.ErrInvalidRequest with errors.Is,
// report option failures as *OptionError, and never echo credential-bearing
// URLs or secret option values.
func Validate(formatName, src string, options map[string]string, policy ValidationPolicy) (Validated, error) {
	f, ok := Lookup(formatName)
	if !ok {
		return Validated{}, fmt.Errorf("%w: unknown report format %q", listing.ErrInvalidRequest, formatName)
	}
	local, err := validateSource(f, src, policy)
	if err != nil {
		return Validated{}, err
	}

	cleaned := make(map[string]string, len(options))
	for _, name := range slices.Sorted(maps.Keys(options)) {
		val := options[name]
		opt, ok := f.Option(name)
		if !ok {
			if runnerOwnedOptions[name] {
				return Validated{}, &OptionError{Option: name, Err: errors.New("runner-owned option cannot be set in format options")}
			}
			return Validated{}, &OptionError{Option: name, Err: fmt.Errorf("format %s has no such option", f.Name)}
		}
		if err := validateOptionValue(f.Name, opt, val, policy); err != nil {
			return Validated{}, &OptionError{Option: name, Err: err}
		}
		cleaned[name] = val
	}

	for _, opt := range f.Options {
		if opt.Required {
			if _, present := cleaned[opt.Name]; !present {
				return Validated{}, &OptionError{Option: opt.Name, Err: errors.New("required")}
			}
		}
	}

	return Validated{
		Format:  f,
		Source:  src,
		Local:   local,
		Options: cleaned,
	}, nil
}

func validateSource(f Format, src string, policy ValidationPolicy) (bool, error) {
	if strings.TrimSpace(src) == "" {
		return false, fmt.Errorf("%w: source is required", listing.ErrInvalidRequest)
	}
	if strings.ContainsRune(src, 0) {
		return false, fmt.Errorf("%w: source contains NUL byte", listing.ErrInvalidRequest)
	}

	if scheme, rest, isURI := strings.Cut(src, "://"); isURI {
		if len(f.Location.Schemes) == 0 {
			return false, fmt.Errorf("%w: format %s accepts only local paths, not remote URIs", listing.ErrInvalidRequest, f.Name)
		}
		if !slices.Contains(f.Location.Schemes, scheme) {
			return false, fmt.Errorf("%w: format %s does not accept scheme %s (want %s)",
				listing.ErrInvalidRequest, f.Name, formatSchemeForError(scheme), formatAllowedSchemes(f.Location.Schemes))
		}
		if err := validateRemoteSourceURI(scheme, rest, src); err != nil {
			return false, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
		}
		return false, nil
	}

	if !f.Location.AcceptsLocalPath {
		return false, fmt.Errorf("%w: format %s does not accept local paths (want %s)",
			listing.ErrInvalidRequest, f.Name, formatAllowedSchemes(f.Location.Schemes))
	}
	if !policy.AllowLocal {
		return false, fmt.Errorf("%w: local path source is not allowed by policy", listing.ErrInvalidRequest)
	}
	return true, nil
}

func validateRemoteSourceURI(scheme, rest, raw string) error {
	if strings.ContainsAny(raw, "?#") {
		return errors.New("source URI must not include a query or fragment")
	}
	authority, _, _ := strings.Cut(rest, "/")
	if strings.Contains(authority, "@") {
		return errors.New("source URI must not include user information")
	}
	if authority == "" {
		return fmt.Errorf("source URI %s:// requires a non-empty target", scheme)
	}
	if hasControlOrSpace(authority) {
		return errors.New("source URI host contains control characters or whitespace")
	}

	// BigQuery dataset URIs allow legacy domain-scoped project IDs such as
	// bq://example.com:my-project.my_dataset, whose colon url.Parse rejects as
	// a non-numeric port. Validate them without url.Parse while enforcing the
	// same userinfo/query/fragment/control-character rules.
	if scheme == "bq" {
		if strings.Contains(rest, "/") {
			return errors.New("source URI must be bq://PROJECT.DATASET without a path")
		}
		if strings.Contains(rest, "%") {
			return errors.New("source URI must not contain percent-escapes")
		}
		if !strings.Contains(rest, ".") {
			return errors.New("source URI must be bq://PROJECT.DATASET")
		}
		return nil
	}

	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("invalid source URI")
	}
	if u.User != nil {
		return errors.New("source URI must not include user information")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return errors.New("source URI must not include a query or fragment")
	}
	if u.Host == "" {
		return fmt.Errorf("source URI %s:// requires a non-empty host", scheme)
	}
	if hasUnsafeDecodedPath(u.Path) || hasControlOrSpace(u.Host) {
		return errors.New("source URI contains unsafe characters")
	}
	return nil
}

func validateOptionValue(formatName string, opt Option, val string, policy ValidationPolicy) error {
	if val == "" {
		return errors.New("empty: leave the option out for its default")
	}
	if strings.ContainsRune(val, 0) {
		return errors.New("contains NUL byte")
	}

	// Enforce security policy before value-specific parsing on privileged options.
	switch opt.Class {
	case source.ClassPlain:
	case source.ClassLocal:
		if !policy.AllowLocal {
			return errors.New("local option is not allowed by policy")
		}
	case source.ClassEndpoint:
		if !policy.AllowEndpointOverride {
			return errors.New("endpoint override is not allowed by policy")
		}
	case source.ClassCredentialRef:
		if !policy.AllowCredentialRef {
			return errors.New("credential reference is not allowed by policy")
		}
	default:
		// Fail closed on any unknown class, matching source.OptionClass.
		if !policy.AllowLocal {
			return errors.New("option class is not allowed by policy")
		}
	}

	if opt.WritesDestination && !policy.AllowStaging {
		return errors.New("staging destination is not allowed by policy")
	}

	switch opt.Type {
	case source.OptionBool:
		if val != "true" && val != "false" {
			return errors.New("want true or false")
		}
		if opt.VersionedOnly && val == "true" && !policy.AllowAllVersions {
			return errors.New("versioned output is not allowed by policy")
		}
	case source.OptionEnum:
		if !slices.Contains(opt.Values, val) {
			return errors.New("want " + strings.Join(opt.Values, ", "))
		}
	case source.OptionString:
		if opt.VersionedOnly && !policy.AllowAllVersions {
			return errors.New("versioned output is not allowed by policy")
		}
		if err := validateOptionURI(formatName, opt.Name, val); err != nil {
			return err
		}
	default:
		return errors.New("unsupported option type")
	}
	return nil
}

// validateOptionURI checks URL-valued options without echoing raw values.
func validateOptionURI(formatName, optName, val string) error {
	switch optName {
	case "endpoint_url":
		if !validHTTPURL(val) {
			if formatName == reader.OriginGCSInsights {
				return errors.New("want http(s)://host[:port]/bigquery/v2/ without user information, a query or a fragment")
			}
			return errors.New("want http(s)://host[:port][/path] without user information, a query or a fragment")
		}
	case "staging":
		if !strings.HasPrefix(val, "gs://") {
			return errors.New("want gs://BUCKET[/PREFIX]")
		}
		rest := strings.TrimPrefix(val, "gs://")
		if err := validateRemoteSourceURI("gs", rest, val); err != nil {
			return errors.New("want gs://BUCKET[/PREFIX] without user information, a query or a fragment")
		}
	case "source_uri":
		scheme, rest, ok := strings.Cut(val, "://")
		if !ok || !validScheme(scheme) || rest == "" {
			return errors.New("want an address with a scheme, such as https://example.org/pub/")
		}
		if strings.ContainsAny(val, "?#") {
			return errors.New("want an address without user information, a query or a fragment")
		}
		u, err := url.Parse(val)
		if err != nil || u.Scheme == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("want an address without user information, a query or a fragment")
		}
	}
	return nil
}

func validHTTPURL(raw string) bool {
	if strings.ContainsAny(raw, "?#") {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil {
		return false
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return false
	}
	return !hasUnsafeDecodedPath(u.Path) && !hasControlOrSpace(u.Host)
}

func hasUnsafeDecodedPath(p string) bool {
	return strings.ContainsFunc(p, func(r rune) bool {
		return r == '?' || r == '#' || r == '%' || r < 0x20 || r == 0x7f
	})
}

func hasControlOrSpace(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool {
		return r <= 0x20 || r == 0x7f
	})
}

func validScheme(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isAlpha {
				return false
			}
		} else if !isAlpha && !isDigit && c != '+' && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func formatSchemeForError(scheme string) string {
	if validScheme(scheme) && len(scheme) <= 32 {
		return fmt.Sprintf("%q", scheme)
	}
	return "<invalid>"
}

func formatAllowedSchemes(schemes []string) string {
	parts := make([]string, len(schemes))
	for i, s := range schemes {
		parts[i] = s + "://"
	}
	return strings.Join(parts, " or ")
}

func optMode() Option {
	return Option{
		Name:    "mode",
		Flag:    "mode",
		Type:    source.OptionEnum,
		Values:  []string{"auto", "stream", "range"},
		Default: "auto",
		Label:   "Sort mode",
		Help:    "How rows are put in key order: auto streams and falls back to range sort with duckdb",
		Class:   source.ClassPlain,
	}
}

func optSeedFrom() Option {
	return Option{
		Name:  "seed_from",
		Flag:  "seed-from",
		Type:  source.OptionString,
		Label: "Seed dataset",
		Help:  "Local directory of a prior dataset of the bucket whose key distribution guides range sorting",
		Class: source.ClassLocal,
	}
}

func optDuckDB(help string) Option {
	return Option{
		Name:    "duckdb",
		Flag:    "duckdb",
		Type:    source.OptionString,
		Default: "duckdb",
		Label:   "DuckDB command",
		Help:    help,
		Class:   source.ClassLocal,
	}
}

func optS3Region() Option {
	return Option{
		Name:        "s3_region",
		Flag:        "s3-region",
		Type:        source.OptionString,
		Label:       "S3 region",
		Help:        "The region of an s3:// source bucket",
		Class:       source.ClassPlain,
		Destination: true,
	}
}

func optS3Profile() Option {
	return Option{
		Name:        "s3_profile",
		Flag:        "s3-profile",
		Type:        source.OptionString,
		Label:       "AWS profile",
		Help:        "A profile in the AWS shared configuration for credentials and region",
		Class:       source.ClassCredentialRef,
		Destination: true,
	}
}

func optGCSCredentialsFile(help string) Option {
	return Option{
		Name:  "gcs_credentials_file",
		Flag:  "gcs-credentials-file",
		Type:  source.OptionString,
		Label: "GCS credentials file",
		Help:  help,
		Class: source.ClassLocal,
	}
}

// formats is the authoritative catalog of report formats supported by swath
// import, in deterministic order, with each format's Options sorted by Name.
var formats = []Format{
	{
		Name:            reader.OriginS3Inventory,
		Label:           "Amazon S3 Inventory",
		Summary:         "an AWS S3 Inventory report (CSV, Parquet or ORC)",
		TargetProtocol:  "s3",
		Schema:          reader.S3ObjectsV1,
		VersionedSchema: reader.S3VersionsV1,
		Location: LocationSpec{
			Schemes:          []string{"s3"},
			AcceptsLocalPath: true,
			Label:            "Manifest or directory",
			Placeholder:      "s3://bucket/path/manifest.json",
			Help:             "An S3 Inventory manifest.json (or its directory), local or s3://BUCKET/PATH",
		},
		ExternalTool: &ExternalTool{
			Name:        "duckdb",
			Requirement: ToolOptional,
			Note:        "Required for ORC reports (with the orc extension) and for range-sorting heavily disordered inputs.",
		},
		Options: []Option{
			{
				Name:          "all_versions",
				Flag:          "all-versions",
				Type:          source.OptionBool,
				Label:         "All versions",
				Help:          "Import every version and delete marker (s3-versions/v1) instead of current objects",
				Class:         source.ClassPlain,
				VersionedOnly: true,
			},
			{
				Name:  "anonymous",
				Flag:  "anonymous",
				Type:  source.OptionBool,
				Label: "Anonymous access",
				Help:  "Read an s3:// source unsigned (a public bucket)",
				Class: source.ClassPlain,
			},
			optDuckDB("The duckdb command line (1.5 or later) for range sorting and ORC reports"),
			{
				Name:        "endpoint_url",
				Flag:        "endpoint-url",
				Type:        source.OptionString,
				Label:       "Endpoint URL",
				Help:        "An S3-compatible endpoint URL for an s3:// source (path-style)",
				Class:       source.ClassEndpoint,
				Destination: true,
			},
			optMode(),
			optS3Profile(),
			optS3Region(),
			optSeedFrom(),
		},
	},
	{
		Name:            reader.OriginS3Metadata,
		Label:           "Amazon S3 Metadata",
		Summary:         "an AWS S3 Metadata live inventory table",
		TargetProtocol:  "s3",
		Schema:          reader.S3ObjectsV1,
		VersionedSchema: reader.S3VersionsV1,
		Location: LocationSpec{
			Schemes:          []string{"s3"},
			AcceptsLocalPath: true,
			Label:            "Bucket or local table",
			Placeholder:      "s3://bucket",
			Help:             "An s3://BUCKET address or a local copy of the S3 Metadata table directory",
		},
		ExternalTool: &ExternalTool{
			Name:        "duckdb",
			Requirement: ToolRequired,
			Note:        "Reads the Apache Iceberg table with its iceberg extension (2.0+ with httpfs and aws for s3://) and sorts rows by range.",
		},
		Options: []Option{
			{
				Name:          "all_versions",
				Flag:          "all-versions",
				Type:          source.OptionBool,
				Label:         "All versions",
				Help:          "Import every version and delete marker (s3-versions/v1) instead of current objects",
				Class:         source.ClassPlain,
				VersionedOnly: true,
			},
			optDuckDB("The duckdb command line that reads the Iceberg table and sorts by range"),
			optS3Profile(),
			optS3Region(),
			optSeedFrom(),
			{
				Name:  "snapshot",
				Flag:  "snapshot",
				Type:  source.OptionString,
				Label: "Snapshot ID",
				Help:  "Decimal Iceberg snapshot ID to pin the read to (default: current snapshot)",
				Class: source.ClassPlain,
			},
		},
	},
	{
		Name:            reader.OriginGCSInsights,
		Label:           "GCS Storage Insights",
		Summary:         "a bucket in a GCS Storage Insights BigQuery dataset",
		TargetProtocol:  "gcs",
		Schema:          reader.GCSObjectsV1,
		VersionedSchema: reader.GCSGenerationsV1,
		Location: LocationSpec{
			Schemes:          []string{"bq"},
			AcceptsLocalPath: false,
			Label:            "BigQuery dataset",
			Placeholder:      "bq://project.dataset",
			Help:             "The linked Storage Insights BigQuery dataset, bq://PROJECT.DATASET",
		},
		ExternalTool: &ExternalTool{
			Name:        "duckdb",
			Requirement: ToolOptional,
			Note:        "Used with staging when exported Parquet files cannot be merged in memory.",
		},
		Options: []Option{
			{
				Name:          "all_versions",
				Flag:          "all-versions",
				Type:          source.OptionBool,
				Label:         "All generations",
				Help:          "Import live and noncurrent generations (gcs-generations/v1) instead of live objects",
				Class:         source.ClassPlain,
				VersionedOnly: true,
			},
			{
				Name:  "billing_project",
				Flag:  "billing-project",
				Type:  source.OptionString,
				Label: "Billing project",
				Help:  "Google Cloud project that runs and pays for BigQuery jobs (default: source project)",
				Class: source.ClassPlain,
				Costs: true,
			},
			{
				Name:     "bucket",
				Flag:     "bucket",
				Type:     source.OptionString,
				Label:    "Bucket",
				Help:     "GCS bucket name to import from the Storage Insights dataset (without gs://)",
				Class:    source.ClassPlain,
				Required: true,
			},
			optDuckDB("The duckdb command line for sorting staging exports that cannot be merged"),
			{
				Name:        "endpoint_url",
				Flag:        "endpoint-url",
				Type:        source.OptionString,
				Label:       "BigQuery endpoint URL",
				Help:        "BigQuery API base URL in place of Google's; receives the credentials' bearer token",
				Class:       source.ClassLocal,
				Destination: true,
			},
			optGCSCredentialsFile("Service-account or authorized-user JSON file (default: Application Default Credentials)"),
			{
				Name:  "location",
				Flag:  "location",
				Type:  source.OptionString,
				Label: "BigQuery location",
				Help:  "BigQuery dataset location such as US or europe-west1 (default: auto-detected)",
				Class: source.ClassPlain,
			},
			{
				Name:    "max_bytes_billed",
				Flag:    "max-bytes-billed",
				Type:    source.OptionString,
				Default: "20GiB",
				Label:   "Max bytes billed",
				Help:    "Upper bound on BigQuery bytes billed across the import's queries",
				Class:   source.ClassPlain,
				Costs:   true,
			},
			{
				Name:              "staging",
				Flag:              "staging",
				Type:              source.OptionString,
				Label:             "Staging prefix",
				Help:              "GCS prefix (gs://BUCKET/PREFIX) where BigQuery exports temporary Parquet files",
				Class:             source.ClassPlain,
				Destination:       true,
				WritesDestination: true,
			},
		},
	},
	{
		Name:           reader.OriginGCSInventory,
		Label:          "GCS Inventory Report",
		Summary:        "a GCS inventory report in Parquet",
		TargetProtocol: "gcs",
		Schema:         reader.GCSObjectsV1,
		Location: LocationSpec{
			Schemes:          []string{"gs"},
			AcceptsLocalPath: true,
			Label:            "Manifest file",
			Placeholder:      "gs://bucket/path/report_manifest.json",
			Help:             "A GCS inventory report _manifest.json, local or gs://BUCKET/PATH",
		},
		ExternalTool: &ExternalTool{
			Name:        "duckdb",
			Requirement: ToolOptional,
			Note:        "Used for range-sorting reports whose shards overlap beyond the in-memory threshold.",
		},
		Options: []Option{
			optDuckDB("The duckdb command line (1.5 or later) that sorts by range"),
			optGCSCredentialsFile("Service-account or authorized-user JSON file for a gs:// manifest (default: ADC)"),
			optMode(),
			optSeedFrom(),
		},
	},
	{
		Name:           reader.OriginHDFSImage,
		Label:          "HDFS NameNode Image",
		Summary:        "an HDFS NameNode image (fsimage) on local disk",
		TargetProtocol: "hdfs",
		Schema:         reader.HDFSEntriesV1,
		Location: LocationSpec{
			AcceptsLocalPath: true,
			Label:            "FSImage file",
			Placeholder:      "/path/to/fsimage_0000000000000004242",
			Help:             "An HDFS NameNode fsimage file on local disk",
		},
		Options: []Option{
			{
				Name:     "hdfs_nameservice",
				Flag:     "hdfs-nameservice",
				Type:     source.OptionString,
				Label:    "HDFS nameservice",
				Help:     "Namespace label recorded as hdfs://NAME in the dataset manifest",
				Class:    source.ClassPlain,
				Required: true,
			},
			{
				Name:  "hdfs_version_file",
				Flag:  "hdfs-version-file",
				Type:  source.OptionString,
				Label: "HDFS VERSION file",
				Help:  "Local VERSION file beside the fsimage whose cluster and block pool IDs are verified and recorded",
				Class: source.ClassLocal,
			},
		},
	},
	{
		Name:           reader.OriginListing,
		Label:          "External Parquet Listing",
		Summary:        "a listing in Parquet of a source swath does not list",
		TargetProtocol: "",
		Schema:         reader.ExternalV1,
		Location: LocationSpec{
			AcceptsLocalPath: true,
			Label:            "Parquet file or directory",
			Placeholder:      "/path/to/listing.parquet",
			Help:             "A local Parquet file or directory of Parquet files with a key column",
		},
		ExternalTool: &ExternalTool{
			Name:        "duckdb",
			Requirement: ToolOptional,
			Note:        "Used for range-sorting heavily overlapping or out-of-order Parquet inputs.",
		},
		Options: []Option{
			optDuckDB("The duckdb command line (1.5 or later) that sorts by range"),
			{
				Name:  "listed_at",
				Flag:  "listed-at",
				Type:  source.OptionString,
				Label: "Listed at",
				Help:  "When the source was listed, in RFC 3339 (default: not recorded)",
				Class: source.ClassPlain,
			},
			optMode(),
			{
				Name:  "partial",
				Flag:  "partial",
				Type:  source.OptionBool,
				Label: "Partial listing",
				Help:  "Record that the listing is known to lack entries of the source",
				Class: source.ClassPlain,
			},
			{
				Name:     "source_uri",
				Flag:     "source-uri",
				Type:     source.OptionString,
				Label:    "Source URI",
				Help:     "URI with scheme describing what was listed, recorded in the dataset manifest",
				Class:    source.ClassPlain,
				Required: true,
			},
		},
	},
}
