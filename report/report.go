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
	"strconv"
	"strings"
	"time"

	storesource "github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/units"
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
// must invoke during conversion. When Requirement is ToolNone, Name is empty.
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
	// "max_bytes_billed"). Flag derives the exact swath import CLI flag name.
	Name string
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
	// WritesStaging reports that giving the option causes the import to write
	// temporary files to a remote staging destination (such as BigQuery exports
	// to GCS).
	WritesStaging bool
	// EnablesVersions reports that enabling the option switches output to the
	// format's versioned schema rather than current objects.
	EnablesVersions bool
}

// Flag returns the exact swath import CLI flag name for o without the leading "--".
func (o Option) Flag() string {
	return strings.ReplaceAll(o.Name, "_", "-")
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
	// Tool describes the external CLI tool this format may or must invoke
	// (Tool.Requirement is ToolNone when the format uses no external tool).
	Tool ExternalTool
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
	return out
}

func lookupFormat(name string) (Format, bool) {
	i := slices.IndexFunc(formats, func(f Format) bool { return f.Name == name })
	if i < 0 {
		return Format{}, false
	}
	return formats[i], true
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
	f, ok := lookupFormat(name)
	if !ok {
		return Format{}, false
	}
	return cloneFormat(f), true
}

// ValidationPolicy controls which privileged sources and options Validate
// permits. Its zero value is fail-closed: local paths, local options, versioned
// outputs, endpoint overrides, credential references, and staging writes are
// all refused unless explicitly enabled.
//
// Treat AllowLocal as full operator-level trust on the runner host: it permits
// local filesystem paths (source paths, seed_from, ca_bundle,
// gcs_credentials_file, s3_credentials_file, hdfs_version_file), executable
// selection (duckdb), reading without verifying the service (no_verify_ssl),
// and Google endpoints, which receive the credentials' OAuth bearer token
// (gcs-inventory endpoint_url, gcs-insights bigquery_endpoint_url).
type ValidationPolicy struct {
	// AllowLocal allows local filesystem source paths and ClassLocal options
	// (duckdb, seed_from, ca_bundle, no_verify_ssl, gcs_credentials_file,
	// s3_credentials_file, hdfs_version_file, gcs-inventory endpoint_url and
	// gcs-insights bigquery_endpoint_url).
	AllowLocal bool
	// AllowAllVersions allows enabling EnablesVersions options (all_versions=true).
	AllowAllVersions bool
	// AllowEndpointOverride allows ClassEndpoint options (s3-inventory endpoint_url).
	AllowEndpointOverride bool
	// AllowCredentialRef allows ClassCredentialRef options (s3_profile).
	AllowCredentialRef bool
	// AllowStaging allows WritesStaging options (gcs-insights staging).
	AllowStaging bool
}

// OptionError is Validate's refusal of a single option. It matches
// listing.ErrInvalidRequest with errors.Is and never quotes secret values,
// credential-bearing URLs, or unsafe untrusted option names.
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

// IsPinned reports whether this validated request reads a fixed,
// already-materialized point-in-time report or snapshot rather than a live
// moving view.
//
// It returns true for s3-inventory, gcs-inventory, hdfs-fsimage, and listing;
// true for s3-metadata if and only if the validated snapshot option is set;
// and false for gcs-insights.
func (v Validated) IsPinned() bool {
	switch v.Format.Name {
	case reader.OriginS3Inventory, reader.OriginGCSInventory, reader.OriginHDFSImage, reader.OriginListing:
		return true
	case reader.OriginS3Metadata:
		return v.Options["snapshot"] != ""
	case reader.OriginGCSInsights:
		return false
	default:
		return false
	}
}

func validFormatNames() string {
	names := make([]string, len(formats))
	for i, f := range formats {
		names[i] = f.Name
	}
	return strings.Join(names, ", ")
}

// Validate checks formatName, src, and options against the format catalog and
// policy without accessing the filesystem, environment, or network.
//
// Errors returned by Validate match listing.ErrInvalidRequest with errors.Is,
// report option failures as *OptionError, and never echo credential-bearing
// URLs, secret option values, or untrusted format/option identifiers.
func Validate(formatName, src string, options map[string]string, policy ValidationPolicy) (Validated, error) {
	f, ok := lookupFormat(formatName)
	if !ok {
		return Validated{}, fmt.Errorf("%w: unknown report format (want %s)", listing.ErrInvalidRequest, validFormatNames())
	}
	local, err := validateSource(f, src, policy)
	if err != nil {
		return Validated{}, err
	}

	values := make(map[string]string, len(options))
	for _, name := range slices.Sorted(maps.Keys(options)) {
		val := options[name]
		idx := slices.IndexFunc(f.Options, func(o Option) bool { return o.Name == name })
		if idx < 0 {
			return Validated{}, &OptionError{Err: fmt.Errorf("unknown option for format %s", f.Name)}
		}
		if err := validateOptionValue(f.Name, f.Options[idx], val, policy); err != nil {
			return Validated{}, &OptionError{Option: name, Err: err}
		}
		values[name] = val
	}

	for _, opt := range f.Options {
		if opt.Required {
			if _, present := values[opt.Name]; !present {
				return Validated{}, &OptionError{Option: opt.Name, Err: errors.New("required")}
			}
		}
	}

	if err := validateCrossOptions(f, local, values); err != nil {
		return Validated{}, err
	}

	return Validated{
		Format:  cloneFormat(f),
		Source:  src,
		Local:   local,
		Options: values,
	}, nil
}

func validateCrossOptions(f Format, local bool, values map[string]string) error {
	if values["anonymous"] == "true" {
		for _, name := range []string{"gcs_credentials_file", "s3_credentials_file", "s3_profile"} {
			if values[name] != "" {
				return &OptionError{Option: "anonymous", Err: errors.New("cannot be combined with " + name)}
			}
		}
	}
	if values["endpoint_url"] != "" {
		for _, name := range []string{"s3_dualstack", "s3_fips"} {
			if values[name] == "true" {
				return &OptionError{Option: name, Err: errors.New("cannot be combined with endpoint_url: it selects among AWS's own endpoints")}
			}
		}
	}
	if values["mode"] == "stream" && values["seed_from"] != "" {
		return &OptionError{Option: "seed_from", Err: errors.New("cannot be combined with mode=stream")}
	}
	if !local {
		return nil
	}
	remote := map[string]string{reader.OriginS3Inventory: "an s3://", reader.OriginS3Metadata: "an s3://", reader.OriginGCSInventory: "a gs://"}[f.Name]
	if remote == "" {
		return nil // a format of local sources alone has no option of a store's
	}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		if storeOption(name) && !switchedOff(f, name, values[name]) {
			return &OptionError{Option: name, Err: errors.New("only valid for " + remote + " source")}
		}
	}
	return nil
}

// switchedOff reports whether the option of f called name is a switch given as
// false, which asks nothing of a store.
func switchedOff(f Format, name, val string) bool {
	opt, ok := f.Option(name)
	return ok && opt.Type == source.OptionBool && val == "false"
}

// storeOption reports whether the option called name says how the store a
// remote source is in is reached.
func storeOption(name string) bool {
	switch name {
	case "anonymous", "ca_bundle", "endpoint_url", "no_verify_ssl":
		return true
	}
	return strings.HasPrefix(name, "s3_") || strings.HasPrefix(name, "gcs_")
}

func validateSource(f Format, src string, policy ValidationPolicy) (bool, error) {
	if strings.TrimSpace(src) == "" {
		return false, fmt.Errorf("%w: source is required", listing.ErrInvalidRequest)
	}
	if strings.ContainsRune(src, 0) {
		return false, fmt.Errorf("%w: source contains NUL byte", listing.ErrInvalidRequest)
	}

	if scheme, _, isURI := strings.Cut(src, "://"); isURI {
		if len(f.Location.Schemes) == 0 {
			return false, fmt.Errorf("%w: format %s accepts only local paths, not remote URIs", listing.ErrInvalidRequest, f.Name)
		}
		if !slices.Contains(f.Location.Schemes, strings.ToLower(scheme)) {
			return false, fmt.Errorf("%w: format %s does not accept scheme %s (want %s)",
				listing.ErrInvalidRequest, f.Name, formatSchemeForError(scheme), formatAllowedSchemes(f.Location.Schemes))
		}
		if err := validateRemoteSourceURI(f.Name, strings.ToLower(scheme), src); err != nil {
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

func validateRemoteSourceURI(formatName, scheme, raw string) error {
	switch formatName {
	case reader.OriginGCSInsights:
		_, _, err := storesource.ParseBQSource(raw)
		return err
	case reader.OriginS3Inventory:
		_, _, err := storesource.ParseObjectURI(raw, "s3")
		return err
	case reader.OriginS3Metadata:
		_, key, err := storesource.ParseObjectURI(raw, "s3")
		if err != nil {
			return err
		}
		if key != "" {
			return errors.New("want s3://BUCKET alone without a path")
		}
		return nil
	case reader.OriginGCSInventory:
		_, key, err := storesource.ParseObjectURI(raw, "gs")
		if err != nil {
			return err
		}
		if key == "" {
			return errors.New("want gs://BUCKET/PATH, the report manifest path")
		}
		return nil
	default:
		_, _, err := storesource.ParseObjectURI(raw, scheme)
		return err
	}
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

	if opt.WritesStaging && !policy.AllowStaging {
		return errors.New("staging destination is not allowed by policy")
	}

	switch opt.Type {
	case source.OptionBool:
		if val != "true" && val != "false" {
			return errors.New("want true or false")
		}
		if opt.EnablesVersions && val == "true" && !policy.AllowAllVersions {
			return errors.New("versioned output is not allowed by policy")
		}
	case source.OptionEnum:
		if !slices.Contains(opt.Values, val) {
			return errors.New("want " + strings.Join(opt.Values, ", "))
		}
	case source.OptionString:
		if opt.EnablesVersions && !policy.AllowAllVersions {
			return errors.New("versioned output is not allowed by policy")
		}
		if err := validateStructuredOption(opt.Name, val); err != nil {
			return err
		}
	default:
		return errors.New("unsupported option type")
	}
	return nil
}

// validateStructuredOption checks format-specific structured string values
// without ever quoting raw input values in error messages.
func validateStructuredOption(optName, val string) error {
	switch optName {
	case "bigquery_endpoint_url":
		if _, ok := storesource.HTTPURL(val); !ok {
			return errors.New("want http(s)://host[:port]/bigquery/v2/ without user information, a query or a fragment")
		}
	case "endpoint_url":
		if _, ok := storesource.HTTPURL(val); !ok {
			return errors.New("want http(s)://host[:port][/path] without user information, a query or a fragment")
		}
	case "staging":
		_, key, err := storesource.ParseObjectURI(val, "gs")
		if err != nil || strings.Contains(key, "*") || !validStagingPrefix(key) {
			return errors.New("want gs://BUCKET[/PREFIX] without a wildcard, user information, a query or a fragment")
		}
	case "source_uri":
		scheme, rest, ok := strings.Cut(val, "://")
		if !ok || !storesource.ValidURIScheme(scheme) || rest == "" {
			return errors.New("want an address with a scheme, such as https://example.org/pub/")
		}
		if strings.ContainsAny(val, "?#") || strings.ContainsFunc(val, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
			return errors.New("want an address without user information, a query or a fragment")
		}
		u, err := url.Parse(val)
		if err != nil || u.Scheme == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("want an address without user information, a query or a fragment")
		}
		if swathListedSchemes[strings.ToLower(scheme)] {
			return errors.New("swath lists this scheme directly (use swath list)")
		}
	case "snapshot":
		id, err := strconv.ParseInt(val, 10, 64)
		if err != nil || id <= 0 || strings.HasPrefix(val, "+") {
			return errors.New("want a positive decimal snapshot ID")
		}
	case "bigquery_billing_project", "gcs_billing_project":
		if !storesource.ValidBQProject(val) {
			return errors.New("want a Google Cloud project ID")
		}
	case "location":
		if !storesource.ValidBQLocation(val) {
			return errors.New("want a BigQuery location, such as US or europe-west1")
		}
	case "s3_region":
		if !storesource.ValidS3Region(val) {
			return errors.New("want an S3 region name, such as us-east-1")
		}
	case "bucket":
		if !storesource.ValidGCSBucketName(val) {
			return errors.New("want a GCS bucket name without gs://")
		}
	case "hdfs_nameservice":
		if !storesource.ValidHDFSNameservice(val) {
			return errors.New("want letters, digits, '.', '-', '_' and ':'")
		}
	case "listed_at":
		at, err := units.ParseTime(val, time.Now())
		if err != nil {
			return errors.New("want a time such as 2026-12-01, 2026-12-01T12:00:00Z or now-2h")
		}
		if at.Start.Unix() < 0 {
			return errors.New("want a time from 1970 to 9999")
		}
	case "max_bytes_billed":
		n, _, err := units.ParseSize(val)
		if err != nil || n <= 0 {
			return errors.New("want a positive byte size, such as 20GiB")
		}
	}
	return nil
}

// swathListedSchemes are the URI schemes (and scheme aliases) that swath lists
// directly, which listing's --source-uri refuses.
var swathListedSchemes = map[string]bool{
	"az":     true,
	"b2":     true,
	"gs":     true,
	"hdfs":   true,
	"r2":     true,
	"s3":     true,
	"t3":     true,
	"tigris": true,
	"vercel": true,
}

func validStagingPrefix(prefix string) bool {
	if prefix == "" {
		return true
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" {
		return false
	}
	for seg := range strings.SplitSeq(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func formatSchemeForError(scheme string) string {
	if storesource.ValidURIScheme(scheme) && len(scheme) <= 32 {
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
		Type:  source.OptionString,
		Label: "Seed dataset",
		Help:  "Local directory of a prior dataset of the bucket whose key distribution guides range sorting",
		Class: source.ClassLocal,
	}
}

func optDuckDB(help string) Option {
	return Option{
		Name:    "duckdb",
		Type:    source.OptionString,
		Default: "duckdb",
		Label:   "DuckDB command",
		Help:    help,
		Class:   source.ClassLocal,
	}
}

// The options of how an S3 bucket is reached, those of swath list's flags of
// the same names; their classes are package source's for them.

func optS3Region() Option {
	return Option{Name: "s3_region", Type: source.OptionString, Label: "S3 region", Class: source.ClassPlain, Destination: true,
		Help: "The region of an s3:// source bucket"}
}

func optS3Profile() Option {
	return Option{Name: "s3_profile", Type: source.OptionString, Label: "AWS profile", Class: source.ClassCredentialRef, Destination: true,
		Help: "A profile in the AWS shared configuration for credentials and region"}
}

func optS3CredentialsFile() Option {
	return Option{Name: "s3_credentials_file", Type: source.OptionString, Label: "AWS credentials file", Class: source.ClassLocal, Destination: true,
		Help: "A shared credentials file read in place of ~/.aws/credentials"}
}

// optS3Switch is a switch that chooses where S3 is asked. Left out, the AWS
// settings of the environment decide; given as false, it turns them off.
func optS3Switch(name, label, help string) Option {
	return Option{Name: name, Type: source.OptionBool, Label: label, Class: source.ClassPlain, Destination: true, Help: help}
}

func optAnonymous(help string) Option {
	return Option{Name: "anonymous", Type: source.OptionBool, Label: "Anonymous access", Class: source.ClassPlain, Help: help}
}

func optCABundle() Option {
	return Option{Name: "ca_bundle", Type: source.OptionString, Label: "CA bundle", Class: source.ClassLocal,
		Help: "A PEM file of certificates trusted besides the system's"}
}

func optNoVerifySSL() Option {
	return Option{Name: "no_verify_ssl", Type: source.OptionBool, Label: "Skip TLS verification", Class: source.ClassLocal,
		Help: "Do not verify the service's TLS certificate (a test endpoint only)"}
}

func optGCSCredentialsFile(help string) Option {
	return Option{
		Name:  "gcs_credentials_file",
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
		Tool: ExternalTool{
			Name:        "duckdb",
			Requirement: ToolOptional,
			Note:        "Required for ORC reports (with the orc extension) and for range-sorting heavily disordered inputs.",
		},
		Options: []Option{
			{
				Name:            "all_versions",
				Type:            source.OptionBool,
				Label:           "All versions",
				Help:            "Import every version and delete marker (s3-versions/v1) instead of current objects",
				Class:           source.ClassPlain,
				EnablesVersions: true,
			},
			optAnonymous("Read an s3:// source unsigned (a public bucket)"),
			optCABundle(),
			optDuckDB("The duckdb command line (1.5 or later) for range sorting and ORC reports"),
			{
				Name:        "endpoint_url",
				Type:        source.OptionString,
				Label:       "Endpoint URL",
				Help:        "An S3-compatible endpoint URL for an s3:// source",
				Class:       source.ClassEndpoint,
				Destination: true,
			},
			optMode(),
			optNoVerifySSL(),
			optS3CredentialsFile(),
			optS3Switch("s3_dualstack", "Dual-stack endpoint", "Use the dual-stack (IPv6) endpoint of an s3:// source"),
			optS3Switch("s3_fips", "FIPS endpoint", "Use the FIPS endpoint of an s3:// source"),
			optS3Switch("s3_path_style", "Path-style addressing", "Address an s3:// source's bucket in the path (default with endpoint_url)"),
			optS3Profile(),
			optS3Region(),
			{Name: "s3_requester_pays", Type: source.OptionBool, Label: "Requester pays", Class: source.ClassPlain, Costs: true,
				Help: "Accept the request charges of a requester-pays bucket"},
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
		Tool: ExternalTool{
			Name:        "duckdb",
			Requirement: ToolRequired,
			Note:        "Reads the Apache Iceberg table with its iceberg and avro extensions (2.0+ with httpfs and aws for s3://) and sorts rows by range.",
		},
		Options: []Option{
			{
				Name:            "all_versions",
				Type:            source.OptionBool,
				Label:           "All versions",
				Help:            "Import every version and delete marker (s3-versions/v1) instead of current objects",
				Class:           source.ClassPlain,
				EnablesVersions: true,
			},
			optDuckDB("The duckdb command line that reads the Iceberg table and sorts by range"),
			optS3CredentialsFile(),
			optS3Profile(),
			optS3Region(),
			optSeedFrom(),
			{
				Name:  "snapshot",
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
		Tool: ExternalTool{
			Name:        "duckdb",
			Requirement: ToolOptional,
			Note:        "Used with staging when exported Parquet files cannot be merged in memory.",
		},
		Options: []Option{
			{
				Name:            "all_versions",
				Type:            source.OptionBool,
				Label:           "All generations",
				Help:            "Import live and noncurrent generations (gcs-generations/v1) instead of live objects",
				Class:           source.ClassPlain,
				EnablesVersions: true,
			},
			{
				Name:  "bigquery_billing_project",
				Type:  source.OptionString,
				Label: "BigQuery billing project",
				Help:  "Google Cloud project that runs and pays for BigQuery jobs (default: source project)",
				Class: source.ClassPlain,
				Costs: true,
			},
			{
				Name:        "bigquery_endpoint_url",
				Type:        source.OptionString,
				Label:       "BigQuery endpoint URL",
				Help:        "BigQuery API base URL in place of Google's; receives the credentials' bearer token",
				Class:       source.ClassLocal,
				Destination: true,
			},
			{
				Name:     "bucket",
				Type:     source.OptionString,
				Label:    "Bucket",
				Help:     "GCS bucket name to import from the Storage Insights dataset (without gs://)",
				Class:    source.ClassPlain,
				Required: true,
			},
			optCABundle(),
			optDuckDB("The duckdb command line for sorting staging exports that cannot be merged"),
			optGCSCredentialsFile("Service-account or authorized-user JSON file (default: Application Default Credentials)"),
			{
				Name:  "location",
				Type:  source.OptionString,
				Label: "BigQuery location",
				Help:  "BigQuery dataset location such as US or europe-west1 (default: auto-detected)",
				Class: source.ClassPlain,
			},
			{
				Name:    "max_bytes_billed",
				Type:    source.OptionString,
				Default: "20GiB",
				Label:   "Max bytes billed",
				Help:    "Upper bound on BigQuery bytes billed across the import's queries",
				Class:   source.ClassPlain,
				Costs:   true,
			},
			optNoVerifySSL(),
			{
				Name:          "staging",
				Type:          source.OptionString,
				Label:         "Staging prefix",
				Help:          "GCS prefix (gs://BUCKET/PREFIX) where BigQuery exports temporary Parquet files",
				Class:         source.ClassPlain,
				Destination:   true,
				WritesStaging: true,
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
		Tool: ExternalTool{
			Name:        "duckdb",
			Requirement: ToolOptional,
			Note:        "Used for range-sorting reports whose shards overlap beyond the in-memory threshold.",
		},
		Options: []Option{
			optAnonymous("Read a gs:// manifest without credentials (a public bucket)"),
			optCABundle(),
			optDuckDB("The duckdb command line (1.5 or later) that sorts by range"),
			{
				Name:        "endpoint_url",
				Type:        source.OptionString,
				Label:       "Endpoint URL",
				Help:        "Cloud Storage JSON API base URL in place of Google's; receives the credentials' bearer token",
				Class:       source.ClassLocal,
				Destination: true,
			},
			{
				Name:  "gcs_billing_project",
				Type:  source.OptionString,
				Label: "Billing project",
				Help:  "Google Cloud project billed for a requester-pays bucket's requests",
				Class: source.ClassPlain,
				Costs: true,
			},
			optGCSCredentialsFile("Service-account or authorized-user JSON file for a gs:// manifest (default: ADC)"),
			optMode(),
			optNoVerifySSL(),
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
		Tool: ExternalTool{Requirement: ToolNone},
		Options: []Option{
			{
				Name:     "hdfs_nameservice",
				Type:     source.OptionString,
				Label:    "HDFS nameservice",
				Help:     "Namespace label recorded as hdfs://NAME in the dataset manifest",
				Class:    source.ClassPlain,
				Required: true,
			},
			{
				Name:  "hdfs_version_file",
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
		Tool: ExternalTool{
			Name:        "duckdb",
			Requirement: ToolOptional,
			Note:        "Used for range-sorting heavily overlapping or out-of-order Parquet inputs.",
		},
		Options: []Option{
			optDuckDB("The duckdb command line (1.5 or later) that sorts by range"),
			{
				Name:  "listed_at",
				Type:  source.OptionString,
				Label: "Listed at",
				Help:  "When the source was listed: an RFC 3339 time, a date (its start in UTC) or now-DURATION (default: not recorded)",
				Class: source.ClassPlain,
			},
			optMode(),
			{
				Name:  "partial",
				Type:  source.OptionBool,
				Label: "Partial listing",
				Help:  "Record that the listing is known to lack entries of the source",
				Class: source.ClassPlain,
			},
			{
				Name:     "source_uri",
				Type:     source.OptionString,
				Label:    "Source URI",
				Help:     "URI with scheme describing what was listed, recorded in the dataset manifest",
				Class:    source.ClassPlain,
				Required: true,
			},
		},
	},
}
