// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/live"
	storesource "github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// A Protocol describes one kind of object store Open reads, so that a
// program can ask a person for a store and its options, and check them with
// DecodeOptions, without code for each kind.
type Protocol struct {
	// Name identifies the protocol: azure_blob, gcs, s3 or vercel_blob. A
	// released name does not change.
	Name string
	// Label is the name for people: "Azure Blob Storage".
	Label string
	// Scheme is the address's scheme, which DecodeOptions takes: az, gs, s3
	// or vercel.
	Scheme string
	// Address are the parts of an address after "://", which slashes join.
	Address []AddressPart
	// Options are the options DecodeOptions takes.
	Options []Option
	// Anonymous reports whether Open reads Options.Anonymous for it.
	Anonymous bool
	// Credentials says where Open finds credentials that no option names.
	Credentials string
	// SourceKind is what a dataset of such a store has in
	// reader.SourceInfo.Kind, and Schema its schema when it holds the
	// current objects.
	SourceKind string
	Schema     reader.SchemaID
}

// An AddressPart is one part of an address: a bucket, or the account that
// holds a container.
type AddressPart struct {
	Name  string // account, bucket, container or store
	Label string // for people: "Storage account"
	// Pattern is a regular expression the whole part matches; empty where
	// Open checks no form.
	Pattern string
}

// An Option describes one option of a protocol, whose value is given as
// text.
type Option struct {
	// Name identifies the option within its protocol. It is the swath
	// command's flag without a provider's prefix: region for --s3-region,
	// endpoint_url for --endpoint-url. A released name does not change.
	Name string
	Type OptionType
	// Values are an enum's values, the default first.
	Values []string
	// Pattern is a regular expression the whole of a string matches; empty
	// for any text.
	Pattern string
	Label   string // for people: "Region"
	Help    string // one sentence, without its period
	Class   OptionClass
	// Identity reports that the option is part of which store an address
	// names: a bucket at another endpoint is another bucket.
	Identity bool
	// Costs reports that the option has the reader's account pay for
	// requests that are the bucket owner's to pay without it.
	Costs bool
}

// OptionType says which text an option takes. Refuse a type you do not
// know.
type OptionType string

const (
	OptionString OptionType = "string" // any text but the empty one
	OptionBool   OptionType = "bool"   // true or false
	OptionEnum   OptionType = "enum"   // one of Option.Values
)

// OptionClass says what taking an option's value from someone else gives
// them. Treat a class you do not know as ClassLocal. No option holds a
// secret.
type OptionClass string

const (
	// ClassPlain is a fact about the store.
	ClassPlain OptionClass = "plain"
	// ClassEndpoint is a URL the reading machine sends signed requests to.
	// Whoever gives it chooses a host for that machine to reach, and
	// receives no credential to use elsewhere but a session token and the
	// key's ID.
	ClassEndpoint OptionClass = "endpoint"
	// ClassCredentialRef names credentials the reading machine holds.
	ClassCredentialRef OptionClass = "credential_ref"
	// ClassLocal is for whoever runs the reading machine alone: a path
	// there, or a URL that a usable token is sent to.
	ClassLocal OptionClass = "local"
)

// An OptionError is DecodeOptions' refusal of one option. It matches
// listing.ErrInvalidRequest, and does not quote the value.
type OptionError struct {
	Option string // the option's name
	Err    error
}

func (e *OptionError) Error() string { return "option " + e.Option + ": " + e.Err.Error() }

func (e *OptionError) Unwrap() []error { return []error{listing.ErrInvalidRequest, e.Err} }

// Protocols returns the protocols whose providers are compiled into the
// program (Open says how), sorted by name. The caller owns the result.
func Protocols() []Protocol {
	var out []Protocol
	for _, p := range protocols {
		if _, ok := live.Lookup(p.Scheme); !ok {
			continue
		}
		d := p.Protocol
		d.Address = slices.Clone(d.Address)
		for _, o := range p.options {
			o.Values = slices.Clone(o.Values)
			d.Options = append(d.Options, o.Option)
		}
		out = append(out, d)
	}
	return out
}

// DecodeOptions returns the Options that values give: the text of each
// option by its name, for the protocol whose address scheme is scheme. An
// S3 endpoint_url without path_style sets S3.PathStyle, as the swath command
// does. Anonymous, MaxRequests and RequestRate are left for the caller.
//
// It reads no file, no environment variable and no network, so Open can
// still refuse what it returns. The first refused option by name is an
// *OptionError. An unknown scheme is listing.ErrInvalidRequest, and one
// whose provider is not compiled in listing.ErrUnsupported.
func DecodeOptions(scheme string, values map[string]string) (Options, error) {
	p, ok := protocolOf(scheme)
	if !ok {
		return Options{}, fmt.Errorf("%w: unknown address scheme %q", listing.ErrInvalidRequest, scheme)
	}
	if _, err := p.provider(); err != nil {
		return Options{}, err
	}

	var opts Options
	for _, name := range slices.Sorted(maps.Keys(values)) {
		i := slices.IndexFunc(p.options, func(o option) bool { return o.Name == name })
		if i < 0 {
			return Options{}, &OptionError{name, fmt.Errorf("%s has no such option", p.Label)}
		}
		if err := p.options[i].decode(&opts, values[name]); err != nil {
			return Options{}, &OptionError{name, err}
		}
	}

	if _, given := values["path_style"]; scheme == "s3" && opts.Endpoint != "" {
		switch {
		case opts.S3.DualStack:
			return Options{}, &OptionError{"dualstack", errAWSEndpoints}
		case opts.S3.FIPS:
			return Options{}, &OptionError{"fips", errAWSEndpoints}
		}
		if !given {
			opts.S3.PathStyle = true
		}
	}
	return opts, nil
}

var errAWSEndpoints = errors.New("not with endpoint_url: it selects among AWS's own endpoints")

// protocol is a Protocol as this package uses it, its Options in options.
type protocol struct {
	Protocol
	pkg     string // the package under this one that provides it
	options []option
}

// option is an Option and the field of Options it gives.
type option struct {
	Option
	text  func(*Options) *string // for a string or an enum
	on    func(*Options) *bool   // for a bool
	check func(string) error     // what Pattern cannot say, or nil
}

// decode checks value and gives it to o's field of opts.
func (o option) decode(opts *Options, value string) error {
	switch {
	case value == "":
		return errors.New("empty: leave the option out for its default")
	case o.Type == OptionBool:
		if value != "true" && value != "false" {
			return errors.New("want true or false")
		}
		*o.on(opts) = value == "true"
		return nil
	case o.Type == OptionEnum && !slices.Contains(o.Values, value):
		return errors.New("want " + strings.Join(o.Values, ", "))
	case o.Pattern != "" && !regexp.MustCompile(o.Pattern).MatchString(value):
		return errors.New("want text that matches " + o.Pattern)
	}
	if o.check != nil {
		if err := o.check(value); err != nil {
			return err
		}
	}
	*o.text(opts) = value
	return nil
}

func protocolOf(scheme string) (protocol, bool) {
	i := slices.IndexFunc(protocols, func(p protocol) bool { return p.Scheme == scheme })
	if i < 0 {
		return protocol{}, false
	}
	return protocols[i], true
}

// provider returns the provider that opens p's addresses, or
// listing.ErrUnsupported naming the import that links it.
func (p protocol) provider() (live.Provider, error) {
	provider, ok := live.Lookup(p.Scheme)
	if !ok {
		linked := "none"
		if s := live.Schemes(); len(s) > 0 {
			linked = strings.Join(s, ", ")
		}
		return live.Provider{}, fmt.Errorf("%w: address scheme %s:// is not compiled in (compiled in: %s); add import _ %q",
			listing.ErrUnsupported, p.Scheme, linked, "github.com/varveio/swath/source/"+p.pkg)
	}
	return provider, nil
}

// endpointURL is the option endpoint_url of a protocol whose service has
// another address of the given form.
func endpointURL(class OptionClass, form, help string) option {
	return option{
		Option: Option{Name: "endpoint_url", Type: OptionString, Label: "Endpoint URL", Help: help, Class: class, Identity: true},
		text:   func(o *Options) *string { return &o.Endpoint },
		check: func(value string) error {
			if _, ok := storesource.HTTPURL(value); !ok {
				return errors.New("want " + form + " without user information, a query or a fragment")
			}
			return nil
		},
	}
}

var caBundle = option{
	Option: Option{Name: "ca_bundle", Type: OptionString, Label: "CA bundle", Class: ClassLocal,
		Help: "A PEM file of certificates to trust besides the system's"},
	text: func(o *Options) *string { return &o.CABundle },
}

// protocols are the protocols swath knows, by name.
var protocols = []protocol{{
	pkg: "azblob",
	Protocol: Protocol{
		Name: "azure_blob", Label: "Azure Blob Storage", Scheme: "az", Anonymous: true,
		Address: []AddressPart{
			{Name: "account", Label: "Storage account", Pattern: `^[a-z0-9]{3,24}$`},
			{Name: "container", Label: "Container"},
		},
		Credentials: "AZURE_STORAGE_SAS_TOKEN, else AZURE_STORAGE_KEY, else Microsoft Entra ID as the Azure SDK finds it",
		SourceKind:  "azure", Schema: reader.AzureObjectsV1,
	},
	options: []option{
		{
			Option: Option{Name: "assume_flat", Type: OptionBool, Label: "Assume a flat namespace", Class: ClassPlain,
				Help: "Take the account's namespace for flat when the account does not say whether it is hierarchical"},
			on: func(o *Options) *bool { return &o.Azure.AssumeFlat },
		},
		caBundle,
		endpointURL(ClassLocal, "http(s)://host[:port][/path]", "The blob service's URL in place of Azure's own, such as Azurite's"),
		{
			Option: Option{Name: "refuse_hns", Type: OptionBool, Label: "Refuse a hierarchical namespace", Class: ClassPlain,
				Help: "Refuse to list an account whose namespace is hierarchical or cannot be established"},
			on: func(o *Options) *bool { return &o.Azure.RefuseHNS },
		},
	},
}, {
	pkg: "gcs",
	Protocol: Protocol{
		Name: "gcs", Label: "Google Cloud Storage", Scheme: "gs", Anonymous: true,
		Address:     []AddressPart{{Name: "bucket", Label: "Bucket"}},
		Credentials: "Application Default Credentials: GOOGLE_APPLICATION_CREDENTIALS, gcloud's file, or the metadata server on Google Cloud",
		SourceKind:  "gcs", Schema: reader.GCSObjectsV1,
	},
	options: []option{
		{
			Option: Option{Name: "billing_project", Type: OptionString, Label: "Billing project", Class: ClassPlain, Costs: true,
				Help: "The project billed for the requests, which a requester-pays bucket needs"},
			text: func(o *Options) *string { return &o.GCS.UserProject },
		},
		caBundle,
		{
			Option: Option{Name: "credentials_file", Type: OptionString, Label: "Credentials file", Class: ClassLocal,
				Help: "A service-account or authorized-user JSON file"},
			text: func(o *Options) *string { return &o.GCS.CredentialsFile },
		},
		endpointURL(ClassLocal, "http(s)://host[:port]/storage/v1/", "The JSON API's base URL in place of Google's own, such as an emulator's"),
	},
}, {
	pkg: "s3",
	Protocol: Protocol{
		Name: "s3", Label: "Amazon S3 or compatible", Scheme: "s3", Anonymous: true,
		Address:     []AddressPart{{Name: "bucket", Label: "Bucket"}},
		Credentials: "The AWS SDK's chain: the environment, the shared configuration's profile, IAM Identity Center, web identity, or the instance's role",
		SourceKind:  "s3", Schema: reader.S3ObjectsV1,
	},
	options: []option{
		caBundle,
		{
			Option: Option{Name: "compat", Type: OptionEnum, Values: []string{"auto", "s3", "r2", "b2"}, Label: "Compatible store", Class: ClassPlain,
				Help: "The store behind the endpoint, where its host name does not tell: Cloudflare R2 (r2), Backblaze B2 (b2) or any other (s3)"},
			text: func(o *Options) *string { return &o.S3.Compat },
		},
		{
			Option: Option{Name: "credentials_file", Type: OptionString, Label: "Credentials file", Class: ClassLocal,
				Help: "A shared credentials file in place of ~/.aws/credentials"},
			text: func(o *Options) *string { return &o.S3.CredentialsFile },
		},
		{
			Option: Option{Name: "dualstack", Type: OptionBool, Label: "Dual-stack endpoint", Class: ClassPlain,
				Help: "Use AWS's dual-stack (IPv6) endpoint"},
			on: func(o *Options) *bool { return &o.S3.DualStack },
		},
		endpointURL(ClassEndpoint, "http(s)://host[:port][/path]", "The URL of an S3-compatible store"),
		{
			Option: Option{Name: "fips", Type: OptionBool, Label: "FIPS endpoint", Class: ClassPlain,
				Help: "Use AWS's FIPS endpoint"},
			on: func(o *Options) *bool { return &o.S3.FIPS },
		},
		{
			Option: Option{Name: "path_style", Type: OptionBool, Label: "Path-style addressing", Class: ClassPlain,
				Help: "Address the bucket in the URL's path, not its host name; the default with an endpoint URL"},
			on: func(o *Options) *bool { return &o.S3.PathStyle },
		},
		{
			Option: Option{Name: "profile", Type: OptionString, Label: "AWS profile", Class: ClassCredentialRef,
				Help: "The shared configuration's profile, for its credentials and region"},
			text: func(o *Options) *string { return &o.S3.Profile },
		},
		{
			Option: Option{Name: "region", Type: OptionString, Pattern: `^[A-Za-z0-9][A-Za-z0-9-]{0,62}$`, Label: "Region", Class: ClassPlain,
				Help: "The bucket's region"},
			text: func(o *Options) *string { return &o.S3.Region },
		},
		{
			Option: Option{Name: "requester_pays", Type: OptionBool, Label: "Requester pays", Class: ClassPlain, Costs: true,
				Help: "Accept the request charges of a requester-pays bucket"},
			on: func(o *Options) *bool { return &o.S3.RequesterPays },
		},
	},
}, {
	pkg: "vercel",
	Protocol: Protocol{
		Name: "vercel_blob", Label: "Vercel Blob", Scheme: "vercel",
		Address:     []AddressPart{{Name: "store", Label: "Store ID", Pattern: `^store_[0-9A-Za-z]+$`}},
		Credentials: "BLOB_READ_WRITE_TOKEN",
		SourceKind:  "vercel", Schema: reader.VercelObjectsV1,
	},
	options: []option{caBundle},
}}
