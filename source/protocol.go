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

// Capabilities reports what operations Swath supports for a protocol.
type Capabilities struct {
	// List reports whether swath list and command.List can list addresses
	// of this protocol.
	List bool
	// Live reports whether source.Open and source.RequestURL open addresses
	// of this protocol for live Page, Lookup, Walk and Describe calls.
	Live bool
	// Refresh reports whether Swath supports targeted live refresh of
	// prefixes on this protocol in general. Specific connections may still
	// not support refresh (see Options.CanRefresh).
	Refresh bool
}

// A Protocol describes one kind of store Swath supports, so that a
// program can ask a person for a store and its options, and check them with
// DecodeOptionValues or DecodeOptions, without code for each kind.
type Protocol struct {
	// Name identifies the protocol: azure_blob, gcs, hdfs, s3 or
	// vercel_blob. A released name does not change.
	Name string
	// Label is the name for people: "Azure Blob Storage".
	Label string
	// Scheme is the address's scheme, which DecodeOptions and
	// DecodeOptionValues take: az, gs, hdfs, s3 or vercel.
	Scheme string
	// Aliases are other address schemes that expand to this protocol at one
	// service, sorted by scheme.
	Aliases []Alias
	// Address lists the parts of an address after "://", joined by "/".
	Address []AddressPart
	// Options are the options DecodeOptionValues and DecodeOptions take,
	// sorted by name. They are the swath command's connection flags but for
	// those that hold a secret or run a command (--azure-sas-token,
	// --s3-bearer-token-command), turn off certificate checks
	// (--no-verify-ssl) or have no field in Options (--request-timeout).
	// --anonymous is Anonymous below.
	Options []Option
	// Anonymous reports whether Open reads Options.Anonymous for it.
	Anonymous bool
	// Capabilities reports which operations (listing, live reads, targeted
	// refresh) Swath supports for this protocol.
	Capabilities Capabilities
	// Credentials says where Open or swath list finds credentials that no
	// option names.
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
	// Pattern is an anchored regular expression that Open holds the part
	// to; empty for a part whose form it leaves to the store.
	Pattern string
}

// An Option describes one option of a protocol, whose value is given as
// text.
type Option struct {
	// Name identifies the option within its protocol. It is the swath
	// command's flag without any provider's prefix, with underscores:
	// region for --s3-region, endpoint_url for --endpoint-url. A released
	// name does not change.
	Name string
	Type OptionType
	// Values are an enum's values, the default first.
	Values []string
	// Pattern is an anchored regular expression a string must match, or
	// empty. DecodeOptions also checks what no pattern says, such as an
	// endpoint_url's form.
	Pattern string
	Label   string // for people: "Region"
	Help    string // one sentence, without its period
	Class   OptionClass
	// Destination reports that giving the option can change the host that
	// requests to the store are sent to. An endpoint_url names any host. The
	// others select among AWS's own, by a region (also one of another
	// partition, or one that a profile or credentials file sets) or a kind of
	// endpoint, or put the bucket's name in the host or not (path_style).
	// Requests for credentials go where the credentials say, which this does
	// not report.
	Destination bool
	// Identity reports that an address with another value of the option
	// names another store: a bucket at another endpoint is another bucket.
	// An S3 region does so only across AWS's partitions (cn-, us-gov-), and
	// is not reported.
	Identity bool
	// Costs reports that giving the option can move the charges for
	// requests from the bucket's owner to the reader (requester_pays) or to
	// the project it names (billing_project).
	Costs bool
	// Repeated reports that the option may be given more than once, in
	// order (DecodeOptionValues). DecodeOptions still accepts a single
	// value for it.
	Repeated bool
}

// OptionType says which text an option takes. Refuse a type you do not
// know.
type OptionType string

const (
	OptionString OptionType = "string" // text that is not empty and matches Option.Pattern
	OptionBool   OptionType = "bool"   // true or false
	OptionEnum   OptionType = "enum"   // one of Option.Values
)

// OptionClass says what taking an option's value from someone else gives
// them. Treat a class you do not know as ClassLocal. No option holds a
// secret.
type OptionClass string

const (
	// ClassPlain is a fact about the store. It can still move requests
	// (Option.Destination) or charges (Option.Costs).
	ClassPlain OptionClass = "plain"
	// ClassEndpoint is a URL the reading machine sends signed requests to.
	// Whoever gives it chooses a host for that machine to reach. The
	// requests carry the key's ID, a signature and any session token, never
	// the secret key.
	ClassEndpoint OptionClass = "endpoint"
	// ClassCredentialRef names credentials the reading machine holds. An
	// AWS profile can also have it run the credential process it configures.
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
		for _, a := range p.aliases {
			a.Defaults = maps.Clone(a.Defaults)
			d.Aliases = append(d.Aliases, a.Alias)
		}
		for _, o := range p.options {
			o.Values = slices.Clone(o.Values)
			d.Options = append(d.Options, o.Option)
		}
		out = append(out, d)
	}
	return out
}

// CanRefresh reports whether a connection with these options supports
// targeted live refresh for the protocol whose address scheme is scheme
// (s3, gs, az, vercel or hdfs).
//
// It returns false for any unknown scheme and for any protocol whose
// Capabilities.Refresh is false (such as hdfs). For S3, both standard
// buckets and Cloudflare R2 (auto-detected or via S3.Compat == "r2")
// support targeted refresh; CanRefresh returns false when S3.Compat is
// unknown, when S3.Compat conflicts with the endpoint's recognized store
// (s3 or b2 on Cloudflare R2, s3 or r2 on Backblaze B2, or b2 on Tigris),
// or when Endpoint is non-empty and not a valid HTTP(S) URL.
func (o Options) CanRefresh(scheme string) bool {
	p, ok := protocolOf(scheme)
	if !ok || !p.Capabilities.Refresh {
		return false
	}
	if scheme == "s3" {
		if o.Endpoint != "" {
			if _, ok := storesource.HTTPURL(o.Endpoint); !ok {
				return false
			}
		}
		switch o.S3.Compat {
		case "", "auto":
			return true
		case "s3":
			return !storesource.CloudflareR2(o.Endpoint) && !storesource.Backblaze(o.Endpoint)
		case "r2":
			return !storesource.Backblaze(o.Endpoint)
		case "b2":
			return !storesource.CloudflareR2(o.Endpoint) && !storesource.Tigris(o.Endpoint)
		default:
			return false
		}
	}
	return true
}

// DecodeOptions returns the Options that values give: the text of each
// option by its name, for the protocol whose address scheme is scheme. For
// a repeated option (Option.Repeated), the single string becomes a
// one-element slice; use DecodeOptionValues to pass multiple values.
//
// Otherwise DecodeOptions behaves identically to DecodeOptionValues.
func DecodeOptions(scheme string, values map[string]string) (Options, error) {
	if len(values) == 0 {
		return DecodeOptionValues(scheme, nil)
	}
	multi := make(map[string][]string, len(values))
	for k, v := range values {
		multi[k] = []string{v}
	}
	return DecodeOptionValues(scheme, multi)
}

// DecodeOptionValues returns the Options that values give: the list of text
// values of each option by its name, for the protocol whose address scheme
// is scheme. An S3 endpoint_url without path_style sets S3.PathStyle, as
// the swath command does. Anonymous, MaxRequests and RequestRate are left
// for the caller.
//
// Non-repeated options require exactly one non-empty value. Repeated
// options (Option.Repeated) require at least one value, reject any empty
// element, and preserve order in a newly allocated slice.
//
// It reads no file, no environment variable and no network, so Open or
// command.List can still refuse what it returns. It checks each option in
// the order of the names, then what they say together, and returns the
// first refusal as an *OptionError. An unknown scheme is
// listing.ErrInvalidRequest, and one whose provider is not compiled in
// listing.ErrUnsupported. It bounds neither the number of values nor their
// length: bound a request before you decode it.
//
// An option left out has Open's default, not always the command's, which
// also takes AWS_USE_FIPS_ENDPOINT, AWS_USE_DUALSTACK_ENDPOINT and the
// endpoint that the AWS environment or profile configures.
func DecodeOptionValues(scheme string, values map[string][]string) (Options, error) {
	p, ok := protocolOf(scheme)
	if !ok {
		return Options{}, fmt.Errorf("%w: unknown address scheme %q", listing.ErrInvalidRequest, scheme)
	}
	if _, err := p.provider(); err != nil {
		return Options{}, err
	}
	return p.decodeOptionValues(values, false)
}

// decodeOptions validates single-valued options against p.options without
// requiring p's provider to be linked. When hasEndpoint is true, S3
// endpoint-incompatible options (dualstack, fips) are rejected even before
// endpoint_url is present in values.
func (p protocol) decodeOptions(values map[string]string, hasEndpoint bool) (Options, error) {
	if len(values) == 0 {
		return p.decodeOptionValues(nil, hasEndpoint)
	}
	multi := make(map[string][]string, len(values))
	for k, v := range values {
		multi[k] = []string{v}
	}
	return p.decodeOptionValues(multi, hasEndpoint)
}

// decodeOptionValues validates values against p.options (in sorted name order)
// and returns the decoded Options without requiring p's provider to be linked.
// When hasEndpoint is true, S3 endpoint-incompatible options (dualstack, fips)
// are rejected even before endpoint_url is present in values.
func (p protocol) decodeOptionValues(values map[string][]string, hasEndpoint bool) (Options, error) {
	var opts Options
	for _, name := range slices.Sorted(maps.Keys(values)) {
		i := slices.IndexFunc(p.options, func(o option) bool { return o.Name == name })
		if i < 0 {
			return Options{}, &OptionError{name, fmt.Errorf("%s has no such option", p.Label)}
		}
		if err := p.options[i].decodeValues(&opts, values[name]); err != nil {
			return Options{}, &OptionError{name, err}
		}
	}

	if _, given := values["path_style"]; p.Scheme == "s3" && (opts.Endpoint != "" || hasEndpoint) {
		switch {
		case opts.S3.DualStack:
			return Options{}, &OptionError{"dualstack", errAWSEndpoints}
		case opts.S3.FIPS:
			return Options{}, &OptionError{"fips", errAWSEndpoints}
		}
		if !given && opts.Endpoint != "" {
			opts.S3.PathStyle = true
		}
	}
	return opts, nil
}

var errAWSEndpoints = errors.New("not with endpoint_url: it selects among AWS's own endpoints")

// protocol is a Protocol as this package uses it, its Aliases in aliases and
// its Options in options.
type protocol struct {
	Protocol
	pkg     string // the package under this one that provides it
	aliases []alias
	options []option
}

// option is an Option and the field of Options it gives.
type option struct {
	Option
	text  func(*Options) *string   // for a single string or an enum
	list  func(*Options) *[]string // for a repeated string
	on    func(*Options) *bool     // for a bool
	check func(string) error       // what Pattern cannot say, or nil
}

// decodeValues checks vals and gives them to o's field of opts.
func (o option) decodeValues(opts *Options, vals []string) error {
	if len(vals) == 0 {
		return errors.New("empty: leave the option out for its default")
	}
	if !o.Repeated {
		if len(vals) > 1 {
			return errors.New("takes a single value")
		}
		return o.decode(opts, vals[0])
	}
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		if err := o.checkText(v); err != nil {
			return err
		}
		out = append(out, v)
	}
	*o.list(opts) = out
	return nil
}

// decode checks a single value and gives it to o's field of opts.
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
	}
	if err := o.checkText(value); err != nil {
		return err
	}
	*o.text(opts) = value
	return nil
}

// checkText validates one non-bool text value against o's enum, pattern and
// custom check.
func (o option) checkText(value string) error {
	switch {
	case value == "":
		return errors.New("empty: leave the option out for its default")
	case o.Type == OptionEnum && !slices.Contains(o.Values, value):
		return errors.New("want " + strings.Join(o.Values, ", "))
	case o.Pattern != "" && !regexp.MustCompile(o.Pattern).MatchString(value):
		return errors.New("want text that matches " + o.Pattern)
	}
	if o.check != nil {
		return o.check(value)
	}
	return nil
}

func protocolOf(scheme string) (protocol, bool) {
	i := slices.IndexFunc(protocols, func(p protocol) bool { return p.Scheme == scheme })
	if i < 0 {
		return protocol{}, false
	}
	return protocols[i], true
}

// addressPatterns holds the compiled AddressPart.Pattern regexps per protocol
// scheme (nil entries where a part has no pattern).
var addressPatterns map[string][]*regexp.Regexp

func init() {
	addressPatterns = make(map[string][]*regexp.Regexp, len(protocols))
	for _, p := range protocols {
		pats := make([]*regexp.Regexp, len(p.Address))
		for i, a := range p.Address {
			if a.Pattern != "" {
				pats[i] = regexp.MustCompile(a.Pattern)
			}
		}
		addressPatterns[p.Scheme] = pats
	}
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
		Option: Option{Name: "endpoint_url", Type: OptionString, Label: "Endpoint URL", Help: help, Class: class, Destination: true, Identity: true},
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
	Option: Option{
		Name: "ca_bundle", Type: OptionString, Class: ClassLocal,
		Label: "CA bundle",
		Help:  "A PEM file of certificates to trust besides the system's",
	},
	text: func(o *Options) *string { return &o.CABundle },
}

// protocols are the protocols swath knows, by name.
var protocols = []protocol{{
	pkg: "azblob",
	Protocol: Protocol{
		Name: "azure_blob", Label: "Azure Blob Storage", Scheme: "az", Anonymous: true,
		Capabilities: Capabilities{List: true, Live: true, Refresh: true},
		Address: []AddressPart{
			{Name: "account", Label: "Storage account", Pattern: `^[a-z0-9]{3,24}$`},
			{Name: "container", Label: "Container"},
		},
		Credentials: "The AZURE_STORAGE_SAS_TOKEN or AZURE_STORAGE_KEY environment variable, else Microsoft Entra ID as the Azure SDK finds it",
		SourceKind:  "azure", Schema: reader.AzureObjectsV1,
	},
	options: []option{
		{
			Option: Option{
				Name: "assume_flat", Type: OptionBool, Class: ClassPlain,
				Label: "Assume a flat namespace",
				Help:  "Take the namespace for flat when the account does not say, also with refuse_hns",
			},
			on: func(o *Options) *bool { return &o.Azure.AssumeFlat },
		},
		caBundle,
		endpointURL(ClassLocal, "http(s)://host[:port][/path]", "The blob service's URL in place of Azure's own, such as Azurite's, without the account"),
		{
			Option: Option{
				Name: "refuse_hns", Type: OptionBool, Class: ClassPlain,
				Label: "Refuse a hierarchical namespace",
				Help:  "Refuse to list an account whose namespace is hierarchical, or unknown without assume_flat",
			},
			on: func(o *Options) *bool { return &o.Azure.RefuseHNS },
		},
	},
}, {
	pkg: "gcs",
	Protocol: Protocol{
		Name: "gcs", Label: "Google Cloud Storage", Scheme: "gs", Anonymous: true,
		Capabilities: Capabilities{List: true, Live: true, Refresh: true},
		Address:      []AddressPart{{Name: "bucket", Label: "Bucket"}},
		Credentials:  "Application Default Credentials: GOOGLE_APPLICATION_CREDENTIALS, gcloud's file, or the metadata server on Google Cloud",
		SourceKind:   "gcs", Schema: reader.GCSObjectsV1,
	},
	options: []option{
		{
			Option: Option{
				Name: "billing_project", Type: OptionString, Class: ClassPlain, Costs: true,
				Label: "Billing project",
				Help:  "The project billed for the requests, which a requester-pays bucket needs",
			},
			text: func(o *Options) *string { return &o.GCS.UserProject },
		},
		caBundle,
		{
			Option: Option{
				Name: "credentials_file", Type: OptionString, Class: ClassLocal,
				Label: "Credentials file",
				Help:  "A service-account or authorized-user JSON file",
			},
			text: func(o *Options) *string { return &o.GCS.CredentialsFile },
		},
		endpointURL(ClassLocal, "http(s)://host[:port]/storage/v1/", "The JSON API's base URL in place of Google's own, such as an emulator's"),
	},
}, {
	pkg: "hdfs",
	Protocol: Protocol{
		Name: "hdfs", Label: "HDFS", Scheme: "hdfs", Anonymous: false,
		Capabilities: Capabilities{List: true, Live: false, Refresh: false},
		Address: []AddressPart{
			{Name: "nameservice", Label: "Nameservice", Pattern: `^[0-9A-Za-z._:-]+$`},
		},
		Credentials: "The HDFS_DELEGATION_TOKEN environment variable (over https only), else HADOOP_USER_NAME or the current OS user",
		SourceKind:  "hdfs", Schema: reader.HDFSEntriesV1,
	},
	options: []option{
		caBundle,
		{
			Option: Option{
				Name: "namenode", Type: OptionString, Class: ClassLocal,
				Destination: true, Identity: true, Repeated: true,
				Label: "NameNode URL",
				Help:  "A NameNode or HttpFS web address, http(s)://host:port, without a path",
			},
			list: func(o *Options) *[]string { return &o.HDFS.NameNodes },
			check: func(value string) error {
				u, ok := storesource.HTTPURL(value)
				if !ok {
					return errors.New("want http(s)://host[:port] without user information, a query or a fragment")
				}
				if strings.Trim(u.Path, "/") != "" {
					return errors.New("want http(s)://host[:port] without a path")
				}
				return nil
			},
		},
	},
}, {
	pkg: "s3",
	Protocol: Protocol{
		Name: "s3", Label: "Amazon S3 or compatible", Scheme: "s3", Anonymous: true,
		Capabilities: Capabilities{List: true, Live: true, Refresh: true},
		Address:      []AddressPart{{Name: "bucket", Label: "Bucket"}},
		Credentials: "The AWS SDK's chain: the environment, the shared configuration's profile, IAM Identity Center, web identity, or the instance's role",
		SourceKind:  "s3", Schema: reader.S3ObjectsV1,
	},
	aliases: []alias{
		{
			Alias: Alias{
				Scheme:            "b2",
				Label:             "Backblaze B2",
				Resolution:        AliasReaderLookup,
				SupportsAnonymous: true,
				Help:              "A Backblaze B2 bucket, using region or looking up the account's S3 endpoint",
			},
			alwaysEndpoint: true,
			expand:         expandB2Alias,
		},
		{
			Alias: Alias{
				Scheme:            "r2",
				Label:             "Cloudflare R2",
				Defaults:          map[string]string{"region": "auto"},
				Resolution:        AliasReaderEnv,
				SupportsAnonymous: false,
				Help:              "A Cloudflare R2 bucket, using the configured R2 endpoint or CLOUDFLARE_ACCOUNT_ID",
			},
			alwaysEndpoint: true,
			expand:         expandR2Alias,
		},
		tigrisAlias("t3"),
		tigrisAlias("tigris"),
	},
	options: []option{
		caBundle,
		{
			Option: Option{
				Name: "compat", Type: OptionEnum, Class: ClassPlain,
				Values: []string{"auto", "s3", "r2", "b2"},
				Label:  "Compatible store",
				Help:   "The store behind the endpoint: told by its host name (auto), Cloudflare R2 (r2), Backblaze B2 (b2) or any other (s3)",
			},
			text: func(o *Options) *string { return &o.S3.Compat },
		},
		{
			Option: Option{
				Name: "credentials_file", Type: OptionString, Class: ClassLocal, Destination: true,
				Label: "Credentials file",
				Help:  "A shared credentials file in place of ~/.aws/credentials",
			},
			text: func(o *Options) *string { return &o.S3.CredentialsFile },
		},
		{
			Option: Option{
				Name: "dualstack", Type: OptionBool, Class: ClassPlain, Destination: true,
				Label: "Dual-stack endpoint",
				Help:  "Use AWS's dual-stack (IPv6) endpoint",
			},
			on: func(o *Options) *bool { return &o.S3.DualStack },
		},
		endpointURL(ClassEndpoint, "http(s)://host[:port][/path]", "The URL of an S3-compatible store"),
		{
			Option: Option{
				Name: "fips", Type: OptionBool, Class: ClassPlain, Destination: true,
				Label: "FIPS endpoint",
				Help:  "Use AWS's FIPS endpoint",
			},
			on: func(o *Options) *bool { return &o.S3.FIPS },
		},
		{
			Option: Option{
				Name: "path_style", Type: OptionBool, Class: ClassPlain, Destination: true,
				Label: "Path-style addressing",
				Help:  "Address the bucket in the URL's path, not its host name; the default with an endpoint URL",
			},
			on: func(o *Options) *bool { return &o.S3.PathStyle },
		},
		{
			Option: Option{
				Name: "profile", Type: OptionString, Class: ClassCredentialRef, Destination: true,
				Label: "AWS profile",
				Help:  "A profile in the AWS shared configuration, for its credentials and region",
			},
			text: func(o *Options) *string { return &o.S3.Profile },
		},
		{
			Option: Option{
				Name: "region", Type: OptionString, Class: ClassPlain, Destination: true,
				Pattern: `^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`,
				Label:   "Region",
				Help:    "The bucket's region",
			},
			text: func(o *Options) *string { return &o.S3.Region },
		},
		{
			Option: Option{
				Name: "requester_pays", Type: OptionBool, Class: ClassPlain, Costs: true,
				Label: "Requester pays",
				Help:  "Accept the request charges of a requester-pays bucket",
			},
			on: func(o *Options) *bool { return &o.S3.RequesterPays },
		},
	},
}, {
	pkg: "vercel",
	Protocol: Protocol{
		Name: "vercel_blob", Label: "Vercel Blob", Scheme: "vercel",
		Capabilities: Capabilities{List: true, Live: true, Refresh: true},
		Address:      []AddressPart{{Name: "store", Label: "Store ID", Pattern: `^store_[0-9A-Za-z]+$`}},
		Credentials:  "The BLOB_READ_WRITE_TOKEN environment variable",
		SourceKind:   "vercel", Schema: reader.VercelObjectsV1,
	},
	options: []option{
		caBundle,
		{
			Option: Option{
				Name: "token_env", Type: OptionString, Class: ClassCredentialRef,
				Pattern: `^[A-Z][A-Z0-9_]{0,100}_READ_WRITE_TOKEN$`,
				Label:   "Token variable",
				Help:    "The environment variable that holds the store's token, such as MEDIA_READ_WRITE_TOKEN",
			},
			text: func(o *Options) *string { return &o.Vercel.TokenEnv },
		},
	},
}}
