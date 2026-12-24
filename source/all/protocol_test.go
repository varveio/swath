// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package all_test

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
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
			if !slices.Contains([]source.OptionClass{source.ClassPlain, source.ClassEndpoint, source.ClassCredentialRef, source.ClassLocal}, o.Class) {
				t.Errorf("%s %s: class %q", p.Name, o.Name, o.Class)
			}
			anchored(t, o.Pattern)
		}
	}
	if want := []string{"az", "gs", "s3", "vercel"}; !slices.Equal(schemes, want) {
		t.Errorf("protocols of schemes %q, want %q", schemes, want)
	}

	before, _ := json.Marshal(protocols)
	for _, p := range protocols {
		p.Address[0].Name = "changed"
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
		"azure_blob ca_bundle": "local", "azure_blob endpoint_url": "local identity",
		"gcs billing_project": "plain costs", "gcs ca_bundle": "local", "gcs credentials_file": "local", "gcs endpoint_url": "local identity",
		"s3 ca_bundle": "local", "s3 credentials_file": "local", "s3 endpoint_url": "endpoint identity", "s3 profile": "credential_ref", "s3 requester_pays": "plain costs",
		"vercel_blob ca_bundle": "local", "vercel_blob token_env": "credential_ref",
	}
	got := map[string]string{}
	for _, p := range source.Protocols() {
		for _, o := range p.Options {
			s := string(o.Class)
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

// TestProtocolsMatchCommand: the published data is what the command has:
// the schema and the source kind of the datasets it writes, and for each
// option a flag of the same name, type and choices.
func TestProtocolsMatchCommand(t *testing.T) {
	prefix := map[string]string{"az": "azure-", "gs": "gcs-", "s3": "s3-", "vercel": "vercel-"}
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("BLOB_READ_WRITE_TOKEN", "vercel_blob_rw_parity_secret")
	// Opening an Azure listing asks the account for its namespace; the
	// others send nothing.
	az := azblobtest.Serve(t, []string{"a"})
	roots := map[string]string{"az": "az://" + az.Account + "/" + az.Container, "gs": "gs://b", "s3": "s3://b", "vercel": "vercel://store_parity"}
	for _, p := range source.Protocols() {
		root := roots[p.Scheme]
		f, err := registry.Lookup(root)
		if err != nil {
			t.Fatal(err)
		}
		if got := f.Schemas[0].ID; got != string(p.Schema) {
			t.Errorf("%s: schema %s, the command writes %s", p.Name, p.Schema, got)
		}

		flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
		options := f.RegisterFlags(flags, false)
		if p.Anonymous {
			if err := flags.Parse([]string{"--anonymous", "--endpoint-url=" + strings.TrimSuffix(az.Endpoint, "/"+az.Account)}); err != nil {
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
			flag := cli.Described(fl)
			if choices := flag.Choices(); !slices.Equal(choices, o.Values) || len(choices) > 0 && flag.Default != o.Values[0] {
				t.Errorf("%s %s: values %q, --%s takes %q by default %q", p.Name, o.Name, o.Values, fl.Name, choices, flag.Default)
			}
			if isSwitch := flag.Metavar == ""; isSwitch != (o.Type == source.OptionBool) {
				t.Errorf("%s %s: type %s, --%s is a switch: %t", p.Name, o.Name, o.Type, fl.Name, isSwitch)
			}
			if o.Type == source.OptionBool && fl.DefValue == "true" {
				t.Errorf("%s %s: --%s is on by default, and the option is off", p.Name, o.Name, fl.Name)
			}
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
			for _, field := range set("", reflect.ValueOf(opts)) {
				if got := fmt.Sprint(at(opts, field)); got != sample(o) && field+" "+o.Name != "S3.PathStyle endpoint_url" {
					t.Errorf("%s %s: %q gives %s %q", p.Name, o.Name, sample(o), field, got)
				}
				given[field] = append(given[field], p.Name+" "+o.Name)
			}
		}
	}
	want := map[string][]string{
		"Endpoint":            {"azure_blob endpoint_url", "gcs endpoint_url", "s3 endpoint_url"},
		"CABundle":            {"azure_blob ca_bundle", "gcs ca_bundle", "s3 ca_bundle", "vercel_blob ca_bundle"},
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
	value := map[reflect.Kind]any{reflect.String: "v", reflect.Bool: true, reflect.Int: 1, reflect.Float64: 1.0}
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
	} {
		if got, err := source.DecodeOptions(tc.scheme, tc.values); err != nil || got != tc.want {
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
	} {
		got, err := source.DecodeOptions(tc.scheme, tc.values)
		if got != (source.Options{}) || !errors.Is(err, listing.ErrInvalidRequest) || errors.Is(err, listing.ErrUnsupported) {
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
