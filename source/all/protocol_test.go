// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package all_test

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// sample is text o takes that is not its default.
func sample(o source.Option) string {
	switch {
	case o.Type == source.OptionBool:
		return "true"
	case o.Type == source.OptionEnum:
		return o.Values[len(o.Values)-1]
	case o.Name == "endpoint_url":
		return "https://store.example"
	case o.Name == "namenode":
		return "https://nn1.example:9871"
	case o.Name == "token_env":
		return "MEDIA_READ_WRITE_TOKEN"
	}
	return "sample"
}

// TestProtocols: what every entry must state for a program that knows no
// protocol by name, and that the caller owns what it is given.
func TestProtocols(t *testing.T) {
	protocols := source.Protocols()
	var schemes []string
	for _, p := range protocols {
		schemes = append(schemes, p.Scheme)
		if p.Name == "" || p.Label == "" || p.Credentials == "" || len(p.Address) == 0 {
			t.Errorf("%s: an empty member in %+v", p.Scheme, p)
		}
		for _, a := range p.Address {
			if a.Name == "" || a.Label == "" {
				t.Errorf("%s: address part %+v has no name or label", p.Name, a)
			}
			anchored(t, a.Pattern)
		}
		if !slices.IsSortedFunc(p.Aliases, func(a, b source.Alias) int { return cmp.Compare(a.Scheme, b.Scheme) }) {
			t.Errorf("%s: aliases are not sorted by scheme", p.Name)
		}
		for _, a := range p.Aliases {
			if a.Scheme == "" || a.Label == "" || a.Help == "" || strings.HasSuffix(a.Help, ".") {
				t.Errorf("%s alias %+v: empty field or trailing period in help", p.Name, a)
			}
			if !slices.Contains([]source.AliasResolution{source.AliasStatic, source.AliasReaderEnv, source.AliasReaderLookup}, a.Resolution) {
				t.Errorf("%s alias %s: unknown resolution %q", p.Name, a.Scheme, a.Resolution)
			}
			if len(a.Defaults) > 0 {
				if _, err := source.DecodeOptions(p.Scheme, a.Defaults); err != nil {
					t.Errorf("%s alias %s: Defaults %v failed DecodeOptions: %v", p.Name, a.Scheme, a.Defaults, err)
				}
			}
		}
		if !p.Capabilities.List {
			t.Errorf("%s: Capabilities.List is false", p.Name)
		}
		if !p.Capabilities.Live && p.Capabilities.Refresh {
			t.Errorf("%s: Capabilities.Refresh is true without Capabilities.Live", p.Name)
		}
		if !slices.IsSortedFunc(p.Options, func(a, b source.Option) int { return cmp.Compare(a.Name, b.Name) }) {
			t.Errorf("%s: options are not sorted by name", p.Name)
		}
		for _, o := range p.Options {
			if o.Label == "" || o.Help == "" || strings.HasSuffix(o.Help, ".") {
				t.Errorf("%s %s: label %q, help %q", p.Name, o.Name, o.Label, o.Help)
			}
			if !slices.Contains([]source.OptionType{source.OptionString, source.OptionBool, source.OptionEnum}, o.Type) || (o.Type == source.OptionEnum) != (len(o.Values) > 0) {
				t.Errorf("%s %s: type %q with values %q", p.Name, o.Name, o.Type, o.Values)
			}
			if o.Repeated && o.Type == source.OptionBool {
				t.Errorf("%s %s: bool option cannot be Repeated", p.Name, o.Name)
			}
			if !slices.Contains([]source.OptionClass{source.ClassPlain, source.ClassEndpoint, source.ClassCredentialRef, source.ClassLocal}, o.Class) {
				t.Errorf("%s %s: class %q", p.Name, o.Name, o.Class)
			}
			anchored(t, o.Pattern)
		}
	}
	if want := []string{"az", "gs", "hdfs", "s3", "vercel"}; !slices.Equal(schemes, want) {
		t.Errorf("protocols of schemes %q, want %q", schemes, want)
	}

	before, _ := json.Marshal(protocols)
	for _, p := range protocols {
		p.Address[0].Name = "changed"
		for i := range p.Aliases {
			p.Aliases[i].Scheme = "changed"
			if p.Aliases[i].Defaults != nil {
				for k := range p.Aliases[i].Defaults {
					p.Aliases[i].Defaults[k] = "changed"
				}
				p.Aliases[i].Defaults["injected"] = "changed"
			}
		}
		for i := range p.Options {
			if o := &p.Options[i]; len(o.Values) > 0 {
				o.Values[0] = "changed"
			}
			p.Options[i].Name = "changed"
		}
	}
	if after, _ := json.Marshal(source.Protocols()); string(after) != string(before) {
		t.Error("a caller's change to its Protocols reaches the next caller")
	}
}

func anchored(t *testing.T, pattern string) {
	t.Helper()
	if _, err := regexp.Compile(pattern); err != nil || pattern != "" && !(strings.HasPrefix(pattern, "^") && strings.HasSuffix(pattern, "$")) {
		t.Errorf("pattern %q does not match a whole value (%v)", pattern, err)
	}
}

// TestProtocolSensitiveOptions: what a host may take from someone else is
// decided here, by name: every option not named is ClassPlain and free.
func TestProtocolSensitiveOptions(t *testing.T) {
	want := map[string]string{
		"azure_blob ca_bundle": "local", "azure_blob endpoint_url": "local destination identity",
		"gcs billing_project": "plain costs", "gcs ca_bundle": "local", "gcs credentials_file": "local", "gcs endpoint_url": "local destination identity",
		"hdfs ca_bundle": "local", "hdfs namenode": "local destination identity",
		"s3 ca_bundle": "local", "s3 credentials_file": "local destination", "s3 endpoint_url": "endpoint destination identity", "s3 profile": "credential_ref destination", "s3 requester_pays": "plain costs",
		"s3 dualstack": "plain destination", "s3 fips": "plain destination", "s3 path_style": "plain destination", "s3 region": "plain destination",
		"vercel_blob ca_bundle": "local", "vercel_blob token_env": "credential_ref",
	}
	got := map[string]string{}
	for _, p := range source.Protocols() {
		for _, o := range p.Options {
			s := string(o.Class)
			if o.Destination {
				s += " destination"
			}
			if o.Identity {
				s += " identity"
			}
			if o.Costs {
				s += " costs"
			}
			if s != "plain" {
				got[p.Name+" "+o.Name] = s
			}
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sensitive options %v, want %v", got, want)
	}
}

// TestProtocolDestinations: Option.Destination is whether the option changes
// the host of the URL a request goes to, for each option that changes no
// more than that.
func TestProtocolDestinations(t *testing.T) {
	s3test.NoCredentials(t)
	dir := t.TempDir()
	write := func(name, text string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_CONFIG_FILE", write("config", "[profile sample]\nregion = eu-west-1\n"))
	t.Setenv("BLOB_READ_WRITE_TOKEN", "vercel_blob_rw_parity_secret")
	t.Setenv("MEDIA_READ_WRITE_TOKEN", "vercel_blob_rw_parity_secret")
	files := map[string]string{
		"s3 credentials_file":  write("credentials", "[default]\nregion = eu-west-1\naws_access_key_id = AK\naws_secret_access_key = s\n"),
		"gcs credentials_file": write("gcs.json", `{"type":"authorized_user","client_id":"c","client_secret":"s","refresh_token":"r"}`),
	}
	roots := map[string]string{"az": "az://acct/c", "gs": "gs://bkt", "s3": "s3://bkt", "vercel": "vercel://store_parity"}
	host := func(p source.Protocol, values map[string]string) string {
		t.Helper()
		opts, err := source.DecodeOptions(p.Scheme, values)
		if err != nil {
			t.Fatal(err)
		}
		u, err := source.RequestURL(t.Context(), roots[p.Scheme], opts)
		if err != nil {
			t.Fatalf("%s %v: %v", p.Name, values, err)
		}
		return u.Host
	}
	for _, p := range source.Protocols() {
		if !p.Capabilities.Live {
			if _, err := source.RequestURL(t.Context(), p.Scheme+"://ns", source.Options{}); !errors.Is(err, listing.ErrUnsupported) {
				t.Errorf("%s: RequestURL on non-live protocol returned %v, want ErrUnsupported", p.Name, err)
			}
			continue
		}
		own := host(p, nil)
		for _, o := range p.Options {
			if o.Name == "ca_bundle" {
				continue // a file of certificates, which says nothing of a host
			}
			value := cmp.Or(files[p.Name+" "+o.Name], sample(o))
			if got := host(p, map[string]string{o.Name: value}); (got != own) != o.Destination {
				t.Errorf("%s %s: requests go to %s, without it to %s, and Destination is %t", p.Name, o.Name, got, own, o.Destination)
			}
		}
	}
}

// Why the flags of the stores on the range engine are not options.
const (
	allVersionsNotOption = "which entries to list, not how to connect"
	anonymousNotOption   = "Options.Anonymous, which the caller sets"
)

// notOptions are the command's flags that no option stands for, by the
// scheme or "" for every one, each with its reason. A flag the command
// gains fails TestProtocolsMatchCommand until it is an option or here.
var notOptions = map[string]map[string]string{
	"": {
		"no-adaptive-limit": "a limit, which the caller sets",
		"request-rate":      "a limit, which the caller sets",
		"no-verify-ssl":     "turns off certificate checks; Options has no such field",
		"request-timeout":   "Options has no such field; a context bounds each call",
	},
	"az": {
		"all-versions":             allVersionsNotOption,
		"anonymous":                anonymousNotOption,
		"azure-sas-token":          "a secret",
		"azure-fetch-immutability": "a column",
		"azure-fetch-metadata":     "a column",
		"azure-fetch-tags":         "a column",
	},
	"gs": {
		"all-versions": allVersionsNotOption,
		"anonymous":    anonymousNotOption,
	},
	"s3": {
		"all-versions":                     allVersionsNotOption,
		"anonymous":                        anonymousNotOption,
		"s3-bearer-token-command":          "a command to run, which prints a secret",
		"s3-bearer-token-refresh-interval": "only for the bearer token command",
		"s3-fetch-owner":                   "a column",
		"s3-listing":                       "which list API a listing uses",
		"no-s3-path-style":                 "path_style=false",
		"no-s3-fips":                       "fips=false",
		"no-s3-dualstack":                  "dualstack=false",
	},
}

// TestProtocolsMatchCommand: the published data is what the command has:
// the schema and the source kind of the datasets it writes, and for each
// option a flag of the same name, type and choices. Every other flag is one
// of notOptions.
func TestProtocolsMatchCommand(t *testing.T) {
	prefix := map[string]string{"az": "azure-", "gs": "gcs-", "hdfs": "hdfs-", "s3": "s3-", "vercel": "vercel-"}
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("BLOB_READ_WRITE_TOKEN", "vercel_blob_rw_parity_secret")
	t.Setenv("HDFS_DELEGATION_TOKEN", "")
	t.Setenv("HADOOP_USER_NAME", "tester")
	// Opening an Azure listing asks the account for its namespace; the
	// others send nothing.
	az := azblobtest.Serve(t, []string{"a"})
	roots := map[string]string{"az": "az://" + az.Account + "/" + az.Container, "gs": "gs://b", "hdfs": "hdfs://analytics", "s3": "s3://b", "vercel": "vercel://store_parity"}
	for _, p := range source.Protocols() {
		root := roots[p.Scheme]
		f, err := registry.Lookup(root)
		if err != nil {
			t.Fatal(err)
		}
		if got := f.Schemas[0].ID; got != string(p.Schema) {
			t.Errorf("%s: schema %s, the command writes %s", p.Name, p.Schema, got)
		}
		var protoAliases []string
		for _, a := range p.Aliases {
			protoAliases = append(protoAliases, a.Scheme)
		}
		if !slices.Equal(protoAliases, f.Aliases) {
			t.Errorf("%s: published aliases %q, the command registers %q", p.Name, protoAliases, f.Aliases)
		}

		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		options := f.RegisterFlags(flags, false)
		switch {
		case p.Anonymous:
			if err := flags.Parse([]string{"--anonymous", "--endpoint-url=" + strings.TrimSuffix(az.Endpoint, "/"+az.Account)}); err != nil {
				t.Fatal(err)
			}
		case p.Scheme == "hdfs":
			if err := flags.Parse([]string{"--hdfs-namenode=http://127.0.0.1:9870"}); err != nil {
				t.Fatal(err)
			}
		}
		src, err := f.Open(t.Context(), registry.Request{Root: root, Options: options, Workers: 1, Warn: func(string, string) {}})
		if err != nil {
			t.Fatal(err)
		}
		if got := src.Locator().Kind; got != p.SourceKind {
			t.Errorf("%s: source kind %s, the command writes %s", p.Name, p.SourceKind, got)
		}

		unplaced := map[string]bool{}
		flags.VisitAll(func(fl *pflag.Flag) { unplaced[fl.Name] = true })
		for _, group := range []string{"", p.Scheme} {
			for name := range notOptions[group] {
				if !unplaced[name] {
					t.Errorf("%s: notOptions names --%s, which the command does not have", p.Name, name)
				}
				delete(unplaced, name)
			}
		}
		for _, o := range p.Options {
			name := strings.ReplaceAll(o.Name, "_", "-")
			fl := flags.Lookup(prefix[p.Scheme] + name)
			if fl == nil {
				fl = flags.Lookup(name)
			}
			if fl == nil {
				t.Errorf("%s: the command has no flag for %s", p.Name, o.Name)
				continue
			}
			if o.Name == "token_env" && o.Pattern != vercel.TokenEnvPattern {
				t.Errorf("%s: pattern %s, the provider reads %s", o.Name, o.Pattern, vercel.TokenEnvPattern)
			}
			if !unplaced[fl.Name] {
				t.Errorf("%s %s: --%s is one of notOptions too", p.Name, o.Name, fl.Name)
			}
			delete(unplaced, fl.Name)
			flag := cli.Described(fl)
			if want := "The " + vercel.TokenEnv + " environment variable"; o.Name == "token_env" && (p.Credentials != want || flag.Default != vercel.TokenEnv) {
				t.Errorf("%s: published credentials %q, --%s by default %q; the provider reads %s", o.Name, p.Credentials, fl.Name, flag.Default, vercel.TokenEnv)
			}
			if choices := flag.Choices(); !slices.Equal(choices, o.Values) || len(choices) > 0 && flag.Default != o.Values[0] {
				t.Errorf("%s %s: values %q, --%s takes %q by default %q", p.Name, o.Name, o.Values, fl.Name, choices, flag.Default)
			}
			if isSwitch := flag.Metavar == ""; isSwitch != (o.Type == source.OptionBool) {
				t.Errorf("%s %s: type %s, --%s is a switch: %t", p.Name, o.Name, o.Type, fl.Name, isSwitch)
			}
			if o.Type == source.OptionBool && fl.DefValue == "true" {
				t.Errorf("%s %s: --%s is on by default, and the option is off", p.Name, o.Name, fl.Name)
			}
			if flag.Repeatable != o.Repeated {
				t.Errorf("%s %s: Repeated %t, --%s Repeatable %t", p.Name, o.Name, o.Repeated, fl.Name, flag.Repeatable)
			}
		}
		for name := range unplaced {
			t.Errorf("%s: --%s is neither an option nor one of notOptions", p.Name, name)
		}
	}
}

// TestAddressPatterns: Open refuses what a published pattern does.
func TestAddressPatterns(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("BLOB_READ_WRITE_TOKEN", "vercel_blob_rw_parity_secret")
	for _, tc := range []struct{ scheme, good, bad, rest string }{
		{"az", "media1", "Media1", "/c"},
		{"az", "abc", "ab", "/c"},
		{"vercel", "store_parity", "store_par-ity", ""},
		{"vercel", "store_parity", "parity", ""},
	} {
		protocols := source.Protocols()
		p := protocols[slices.IndexFunc(protocols, func(p source.Protocol) bool { return p.Scheme == tc.scheme })]
		for part, want := range map[string]bool{tc.good: true, tc.bad: false} {
			if got := regexp.MustCompile(p.Address[0].Pattern).MatchString(part); got != want {
				t.Errorf("%s: the pattern matches %q: %t, want %t", p.Name, part, got, want)
			}
			src, err := source.Open(t.Context(), tc.scheme+"://"+part+tc.rest, source.Options{Anonymous: true})
			if err == nil {
				src.Close()
			}
			if want != (err == nil) || !want && !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("%s: Open with %q: %v, want it opened: %t", p.Name, part, err, want)
			}
		}
	}

	// Listing-only HDFS: published nameservice pattern matches hdfs.ValidNameservice.
	protocols := source.Protocols()
	hdfsProto := protocols[slices.IndexFunc(protocols, func(p source.Protocol) bool { return p.Scheme == "hdfs" })]
	hdfsRe := regexp.MustCompile(hdfsProto.Address[0].Pattern)
	for _, ns := range []string{"analytics", "ns-1.prod_0:8020", "", "ns/sub", "ns space", "ns@host", "ns?q"} {
		if got, want := hdfsRe.MatchString(ns), hdfs.ValidNameservice(ns); got != want {
			t.Errorf("hdfs pattern matches %q: %t, hdfs.ValidNameservice: %t", ns, got, want)
		}
	}
}

// TestDecodeOptionsReachesOptions: each option gives one field of
// source.Options, and every field but the caller's own is some option's: a
// field source.Options gains fails here until an option gives it.
func TestDecodeOptionsReachesOptions(t *testing.T) {
	given := map[string][]string{}
	for _, p := range source.Protocols() {
		for _, o := range p.Options {
			opts, err := source.DecodeOptions(p.Scheme, map[string]string{o.Name: sample(o)})
			if err != nil {
				t.Errorf("%s %s: %v", p.Name, o.Name, err)
			}
			wantVal := sample(o)
			if o.Repeated {
				wantVal = fmt.Sprint([]string{sample(o)})
			}
			for _, field := range set("", reflect.ValueOf(opts)) {
				if got := fmt.Sprint(at(opts, field)); got != wantVal && field+" "+o.Name != "S3.PathStyle endpoint_url" {
					t.Errorf("%s %s: %q gives %s %q, want %q", p.Name, o.Name, sample(o), field, got, wantVal)
				}
				given[field] = append(given[field], p.Name+" "+o.Name)
			}
		}
	}
	want := map[string][]string{
		"Endpoint":            {"azure_blob endpoint_url", "gcs endpoint_url", "s3 endpoint_url"},
		"CABundle":            {"azure_blob ca_bundle", "gcs ca_bundle", "hdfs ca_bundle", "s3 ca_bundle", "vercel_blob ca_bundle"},
		"S3.Region":           {"s3 region"},
		"S3.PathStyle":        {"s3 endpoint_url", "s3 path_style"},
		"S3.Profile":          {"s3 profile"},
		"S3.CredentialsFile":  {"s3 credentials_file"},
		"S3.Compat":           {"s3 compat"},
		"S3.RequesterPays":    {"s3 requester_pays"},
		"S3.FIPS":             {"s3 fips"},
		"S3.DualStack":        {"s3 dualstack"},
		"GCS.CredentialsFile": {"gcs credentials_file"},
		"GCS.UserProject":     {"gcs billing_project"},
		"Azure.RefuseHNS":     {"azure_blob refuse_hns"},
		"Azure.AssumeFlat":    {"azure_blob assume_flat"},
		"Vercel.TokenEnv":     {"vercel_blob token_env"},
		"HDFS.NameNodes":      {"hdfs namenode"},
	}
	if !reflect.DeepEqual(given, want) {
		t.Errorf("fields and the options that give them:\n%v\nwant\n%v", given, want)
	}

	var all source.Options
	fill(reflect.ValueOf(&all).Elem())
	for _, field := range set("", reflect.ValueOf(all)) {
		if caller := []string{"Anonymous", "MaxRequests", "RequestRate"}; given[field] == nil && !slices.Contains(caller, field) {
			t.Errorf("no option gives source.Options.%s", field)
		}
	}
}

// at is the field of opts named name ("S3.Region").
func at(opts source.Options, name string) any {
	v := reflect.ValueOf(opts)
	for part := range strings.SplitSeq(name, ".") {
		v = v.FieldByName(part)
	}
	return v.Interface()
}

// set are the names of v's fields that are not zero ("S3.Region").
func set(name string, v reflect.Value) []string {
	var out []string
	for i := range v.NumField() {
		f, at := v.Field(i), name+v.Type().Field(i).Name
		switch {
		case f.Kind() == reflect.Struct:
			out = append(out, set(at+".", f)...)
		case !f.IsZero():
			out = append(out, at)
		}
	}
	return out
}

func fill(v reflect.Value) {
	value := map[reflect.Kind]any{reflect.String: "v", reflect.Bool: true, reflect.Int: 1, reflect.Float64: 1.0, reflect.Slice: []string{"v"}}
	for i := range v.NumField() {
		if f := v.Field(i); f.Kind() == reflect.Struct {
			fill(f)
		} else {
			f.Set(reflect.ValueOf(value[f.Kind()]))
		}
	}
}

func TestDecodeOptions(t *testing.T) {
	const endpoint = "http://127.0.0.1:9000/base"
	for _, tc := range []struct {
		scheme string
		values map[string]string
		want   source.Options
	}{
		{"s3", nil, source.Options{}},
		{"s3", map[string]string{"region": "eu-west-1", "fips": "true", "dualstack": "false"}, source.Options{S3: source.S3Options{Region: "eu-west-1", FIPS: true}}},
		{"s3", map[string]string{"endpoint_url": endpoint}, source.Options{Endpoint: endpoint, S3: source.S3Options{PathStyle: true}}},
		{"s3", map[string]string{"endpoint_url": endpoint, "path_style": "false", "fips": "false"}, source.Options{Endpoint: endpoint}},
		{"gs", map[string]string{"endpoint_url": endpoint}, source.Options{Endpoint: endpoint}},
		{"hdfs", map[string]string{"namenode": "https://nn1.example:9871", "ca_bundle": "/etc/ca.pem"}, source.Options{CABundle: "/etc/ca.pem", HDFS: source.HDFSOptions{NameNodes: []string{"https://nn1.example:9871"}}}},
	} {
		if got, err := source.DecodeOptions(tc.scheme, tc.values); err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s %v: %+v, %v; want %+v", tc.scheme, tc.values, got, err, tc.want)
		}
	}
}

func TestDecodeOptionsRefuses(t *testing.T) {
	const secret = "SAMPLESECRET"
	for _, tc := range []struct {
		scheme string
		values map[string]string
		option string // the refused one; "" for the scheme
	}{
		{"ftp", nil, ""},
		{"gcs", nil, ""}, // a protocol's name, not its scheme
		{"s3", map[string]string{"assume_flat": "true"}, "assume_flat"},
		{"s3", map[string]string{"Region": "r"}, "Region"},
		{"s3", map[string]string{"region": ""}, "region"},
		{"s3", map[string]string{"profile": ""}, "profile"},
		{"vercel", map[string]string{"token_env": "AWS_SECRET_ACCESS_KEY"}, "token_env"},
		{"s3", map[string]string{"fips": ""}, "fips"},
		{"s3", map[string]string{"fips": "1"}, "fips"},
		{"s3", map[string]string{"compat": "R2"}, "compat"},
		{"s3", map[string]string{"region": "x.evil.example/"}, "region"},
		{"s3", map[string]string{"region": "r\n"}, "region"},
		{"s3", map[string]string{"region": "us-east-1-"}, "region"},
		{"s3", map[string]string{"endpoint_url": "https://:9000"}, "endpoint_url"},
		{"s3", map[string]string{"endpoint_url": "https://store.example", "fips": "true", "region": ""}, "region"}, // each value before what they say together
		{"s3", map[string]string{"endpoint_url": "store.example"}, "endpoint_url"},
		{"s3", map[string]string{"endpoint_url": "https://key:" + secret + "@store.example"}, "endpoint_url"},
		{"az", map[string]string{"endpoint_url": "https://store.example/?sig=" + secret}, "endpoint_url"},
		{"s3", map[string]string{"endpoint_url": "https://store.example", "fips": "true"}, "fips"},
		{"s3", map[string]string{"endpoint_url": "https://store.example", "dualstack": "true"}, "dualstack"},
		{"s3", map[string]string{"region": "", "fips": "", "path_style": ""}, "fips"}, // the first by name
		{"hdfs", map[string]string{"namenode": ""}, "namenode"},
		{"hdfs", map[string]string{"namenode": "https://nn1.example:9871/webhdfs/v1"}, "namenode"},
		{"hdfs", map[string]string{"namenode": "https://user:" + secret + "@nn1.example:9871"}, "namenode"},
		{"hdfs", map[string]string{"namenode": "https://nn1.example:9871/?delegation=" + secret}, "namenode"},
		{"hdfs", map[string]string{"endpoint_url": "https://nn1.example:9871"}, "endpoint_url"},
	} {
		got, err := source.DecodeOptions(tc.scheme, tc.values)
		if !reflect.ValueOf(got).IsZero() || !errors.Is(err, listing.ErrInvalidRequest) || errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("%s %v: %+v, %v; want ErrInvalidRequest alone", tc.scheme, tc.values, got, err)
			continue
		}
		var refused *source.OptionError
		if errors.As(err, &refused) != (tc.option != "") || refused != nil && refused.Option != tc.option {
			t.Errorf("%s %v: %v; want option %q refused", tc.scheme, tc.values, err, tc.option)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the error quotes the value: %v", tc.scheme, err)
		}
	}
}

func TestDecodeOptionValues(t *testing.T) {
	in := []string{"https://nn2.example:9871", "http://nn1.example:9870/"}
	got, err := source.DecodeOptionValues("hdfs", map[string][]string{
		"namenode":  in,
		"ca_bundle": {"/etc/hdfs-ca.pem"},
	})
	if err != nil {
		t.Fatalf("DecodeOptionValues: %v", err)
	}
	want := source.Options{
		CABundle: "/etc/hdfs-ca.pem",
		HDFS:     source.HDFSOptions{NameNodes: []string{"https://nn2.example:9871", "http://nn1.example:9870/"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("DecodeOptionValues = %+v, want %+v", got, want)
	}
	// Mutating the caller's slice must not affect decoded options.
	in[0] = "https://mutated.example:9871"
	if got.HDFS.NameNodes[0] != "https://nn2.example:9871" {
		t.Errorf("caller slice mutation reached decoded NameNodes: %q", got.HDFS.NameNodes)
	}

	// Single-valued S3 options with endpoint_url still imply path_style.
	s3Opts, err := source.DecodeOptionValues("s3", map[string][]string{
		"endpoint_url": {"http://127.0.0.1:9000"},
		"region":       {"us-east-1"},
	})
	if err != nil {
		t.Fatalf("s3 DecodeOptionValues: %v", err)
	}
	if !reflect.DeepEqual(s3Opts, source.Options{Endpoint: "http://127.0.0.1:9000", S3: source.S3Options{Region: "us-east-1", PathStyle: true}}) {
		t.Errorf("s3 DecodeOptionValues = %+v", s3Opts)
	}
}

func TestDecodeOptionValuesRefuses(t *testing.T) {
	const secret = "SAMPLESECRET"
	for _, tc := range []struct {
		name   string
		scheme string
		values map[string][]string
		option string
	}{
		{"unknown scheme", "ftp", nil, ""},
		{"non-repeated zero values", "s3", map[string][]string{"region": {}}, "region"},
		{"non-repeated nil values", "s3", map[string][]string{"region": nil}, "region"},
		{"non-repeated multiple values", "s3", map[string][]string{"region": {"us-east-1", "us-west-2"}}, "region"},
		{"non-repeated bool multiple values", "s3", map[string][]string{"fips": {"true", "false"}}, "fips"},
		{"non-repeated ca_bundle multiple values", "hdfs", map[string][]string{"ca_bundle": {"/a.pem", "/b.pem"}}, "ca_bundle"},
		{"repeated zero values", "hdfs", map[string][]string{"namenode": {}}, "namenode"},
		{"repeated nil values", "hdfs", map[string][]string{"namenode": nil}, "namenode"},
		{"repeated empty element first", "hdfs", map[string][]string{"namenode": {"", "https://nn1.example:9871"}}, "namenode"},
		{"repeated empty element second", "hdfs", map[string][]string{"namenode": {"https://nn1.example:9871", ""}}, "namenode"},
		{"repeated invalid element with secret", "hdfs", map[string][]string{"namenode": {"https://nn1.example:9871", "https://u:" + secret + "@nn2.example:9871"}}, "namenode"},
		{"repeated path rejected", "hdfs", map[string][]string{"namenode": {"https://nn1.example:9871/path"}}, "namenode"},
		{"sorted option order", "hdfs", map[string][]string{"namenode": {}, "ca_bundle": {}}, "ca_bundle"},
		{"unknown option with empty slice", "hdfs", map[string][]string{"unknown": nil}, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := source.DecodeOptionValues(tc.scheme, tc.values)
			if !reflect.ValueOf(got).IsZero() || !errors.Is(err, listing.ErrInvalidRequest) || errors.Is(err, listing.ErrUnsupported) {
				t.Fatalf("got (%+v, %v), want zero Options and ErrInvalidRequest alone", got, err)
			}
			var refused *source.OptionError
			if errors.As(err, &refused) != (tc.option != "") || refused != nil && refused.Option != tc.option {
				t.Errorf("err %v, want option %q refused", err, tc.option)
			}
			if strings.Contains(err.Error(), secret) {
				t.Errorf("error quotes secret: %v", err)
			}
		})
	}
}

func TestProtocolCapabilities(t *testing.T) {
	want := map[string]source.Capabilities{
		"az":     {List: true, Live: true, Refresh: true},
		"gs":     {List: true, Live: true, Refresh: true},
		"hdfs":   {List: true, Live: false, Refresh: false},
		"s3":     {List: true, Live: true, Refresh: true},
		"vercel": {List: true, Live: true, Refresh: true},
	}
	got := map[string]source.Capabilities{}
	for _, p := range source.Protocols() {
		got[p.Scheme] = p.Capabilities
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Capabilities = %+v, want %+v", got, want)
	}
}

func TestCanRefresh(t *testing.T) {
	const r2Endpoint = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"
	const r2EU = "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com"
	const b2Endpoint = "https://s3.us-east-005.backblazeb2.com"
	const tigrisEndpoint = "https://t3.storage.dev"
	for _, tc := range []struct {
		name   string
		scheme string
		opts   source.Options
		want   bool
	}{
		{"s3 default", "s3", source.Options{}, true},
		{"s3 aws endpoint", "s3", source.Options{Endpoint: "https://s3.us-east-1.amazonaws.com"}, true},
		{"s3 minio endpoint", "s3", source.Options{Endpoint: "http://127.0.0.1:9000"}, true},
		{"s3 compat b2 default endpoint", "s3", source.Options{S3: source.S3Options{Compat: "b2"}}, true},
		{"s3 b2 host default compat", "s3", source.Options{Endpoint: b2Endpoint}, true},
		{"s3 b2 host compat b2", "s3", source.Options{Endpoint: b2Endpoint, S3: source.S3Options{Compat: "b2"}}, true},
		{"s3 b2 host compat s3 refused", "s3", source.Options{Endpoint: b2Endpoint, S3: source.S3Options{Compat: "s3"}}, false},
		{"s3 b2 host compat r2 refused", "s3", source.Options{Endpoint: b2Endpoint, S3: source.S3Options{Compat: "r2"}}, false},
		{"s3 tigris host default compat", "s3", source.Options{Endpoint: tigrisEndpoint}, true},
		{"s3 tigris host compat b2 refused", "s3", source.Options{Endpoint: tigrisEndpoint, S3: source.S3Options{Compat: "b2"}}, false},
		{"s3 r2 host default compat refreshes via folder walk", "s3", source.Options{Endpoint: r2Endpoint}, true},
		{"s3 r2 eu host auto compat refreshes via folder walk", "s3", source.Options{Endpoint: r2EU, S3: source.S3Options{Compat: "auto"}}, true},
		{"s3 r2 host compat r2 refreshes via folder walk", "s3", source.Options{Endpoint: r2Endpoint, S3: source.S3Options{Compat: "r2"}}, true},
		{"s3 compat r2 custom host refreshes via folder walk", "s3", source.Options{Endpoint: "https://r2-proxy.example.com", S3: source.S3Options{Compat: "r2"}}, true},
		{"s3 compat r2 no endpoint", "s3", source.Options{S3: source.S3Options{Compat: "r2"}}, true},
		{"s3 compat s3 on r2 host refused", "s3", source.Options{Endpoint: r2Endpoint, S3: source.S3Options{Compat: "s3"}}, false},
		{"s3 compat b2 on r2 host refused", "s3", source.Options{Endpoint: r2Endpoint, S3: source.S3Options{Compat: "b2"}}, false},
		{"s3 unknown compat refused", "s3", source.Options{S3: source.S3Options{Compat: "unknown"}}, false},
		{"s3 malformed r2 bare host refused", "s3", source.Options{Endpoint: "0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"}, false},
		{"s3 malformed r2 userinfo refused", "s3", source.Options{Endpoint: "https://user:pass@0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"}, false},
		{"s3 malformed r2 query refused", "s3", source.Options{Endpoint: r2Endpoint + "?foo=bar"}, false},
		{"s3 malformed r2 scheme refused", "s3", source.Options{Endpoint: "ftp://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"}, false},
		{"gcs default", "gs", source.Options{}, true},
		{"gcs ignores s3 compat conflict", "gs", source.Options{Endpoint: r2Endpoint, S3: source.S3Options{Compat: "s3"}}, true},
		{"azure default", "az", source.Options{}, true},
		{"vercel default", "vercel", source.Options{}, true},
		{"hdfs default", "hdfs", source.Options{}, false},
		{"hdfs with namenodes", "hdfs", source.Options{HDFS: source.HDFSOptions{NameNodes: []string{"https://nn1.example:9871"}}}, false},
		{"unknown scheme", "ftp", source.Options{}, false},
		{"empty scheme", "", source.Options{}, false},
		{"protocol name not scheme", "gcs", source.Options{}, false},
		{"alias scheme not protocol scheme", "r2", source.Options{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.opts.CanRefresh(tc.scheme); got != tc.want {
				t.Errorf("Options(%+v).CanRefresh(%q) = %t, want %t", tc.opts, tc.scheme, got, tc.want)
			}
		})
	}
}
