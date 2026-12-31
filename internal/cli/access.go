// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/client"
)

// The flags that say how a store is reached: which endpoint, whose
// credentials, what trust. swath list takes them for the store it lists, and
// a kind of swath import for the store its SOURCE is in, from here, so that a
// flag has one name, value, default and help on both, and one rule for what
// it may not be combined with.

// StoreFlags are the flags of a store whose endpoint can be replaced and
// which can be read without credentials, filling s.
func StoreFlags(s *source.Store) []Flag {
	return []Flag{
		{Name: anonymousFlag, Familiar: []string{"no-sign-request"}, Value: Switch(&s.Anonymous), Usage: "send no credentials (a public bucket or container)",
			Long: "Ignores any configured. For S3 it takes the region and the endpoint_url of the profile from the shared config file (~/.aws/config) and reads nothing else of the AWS files, so a missing profile or a broken file fails nothing. Without it a source with no usable credentials fails (auth) before anything is read."},
		{Name: endpointFlag, Familiar: []string{"endpoint"}, Shown: ShownURL, Value: Text(&s.Endpoint), Metavar: "URL", Usage: "the service URL in place of the provider's own (emulators, MinIO)",
			Long: "S3: path-style addressing unless --no-s3-path-style; default AWS_ENDPOINT_URL_S3, else AWS_ENDPOINT_URL, else the profile's endpoint_url. GCS: the JSON API base URL (fake-gcs-server). Azure Blob: the blob service URL, the account then its first path segment (Azurite). User information, a query and a fragment are refused.", Resumed: "Part of the listing's resume identity."},
	}
}

// TrustFlags are the flags of how a service's TLS certificate is verified,
// filling t.
func TrustFlags(t *source.Trust) []Flag {
	return []Flag{
		{Name: caBundleFlag, Shown: ShownPlace, Value: File(&t.CABundle), Metavar: "FILE", Usage: "trust the certificates in this PEM file besides the system's",
			Long: "For a service behind a private certificate authority. S3: default AWS_CA_BUNDLE."},
		{Name: noVerifyFlag, Value: Switch(&t.NoVerify), Usage: "do not verify the service's TLS certificate (warns)",
			Long: "For a test endpoint only.", Resumed: "A resumed listing replays it, and warns again."},
	}
}

// choice is a switch with two flags, --x and --no-x: what the last of them
// said, and whether either was given, which else leaves the default.
type choice struct{ on, set bool }

// flag is the value of the flag that says on.
func (c *choice) flag(on bool) pflag.Value {
	return Func(func(s string) error {
		v, err := strconv.ParseBool(s)
		if err != nil {
			return errors.New("want true or false")
		}
		c.on, c.set = v == on, true
		return nil
	})
}

// S3Access is how a bucket of S3's is reached, as the flags give it. The zero
// S3Access is no flag given: the AWS CLI's settings.
type S3Access struct {
	source.Store
	source.Trust
	Region          string
	Profile         string
	CredentialsFile string
	RequestPayer    bool

	pathStyle, fips, dualStack choice
}

// IdentityFlags are the flags of the bucket's region and whose credentials
// ask for it.
func (a *S3Access) IdentityFlags() []Flag {
	return []Flag{
		{Name: "s3-region", Familiar: []string{"region"}, Value: Text(&a.Region), Metavar: "NAME", Usage: "the bucket's region",
			Long: "Default: AWS_REGION, AWS_DEFAULT_REGION, the profile's, else us-east-1."},
		{Name: "s3-profile", Familiar: []string{"profile"}, Value: Text(&a.Profile), Metavar: "NAME", Usage: "the shared config profile: its credentials, region and endpoint",
			Long: "Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS)."},
		{Name: "s3-credentials-file", Shown: ShownPlace, Value: File(&a.CredentialsFile), Metavar: "FILE", Usage: "read this shared credentials file in place of ~/.aws/credentials",
			Long: "Default: AWS_SHARED_CREDENTIALS_FILE, else ~/.aws/credentials. A file that cannot be opened is refused. Credentials in the environment still come first, unless --s3-profile names a profile."},
	}
}

// ServiceFlags are the flags of which of S3's endpoints is asked, and how.
func (a *S3Access) ServiceFlags() []Flag {
	return []Flag{
		{Name: "s3-requester-pays", Familiar: []string{"requester-pays", "request-payer"}, Value: Switch(&a.RequestPayer), Usage: "accept the request charges of a requester-pays bucket"},
		{Name: "s3-path-style", Familiar: []string{"path-style", "force-path-style"}, Value: a.pathStyle.flag(true), Usage: "address the bucket in the path (default with --endpoint-url)"},
		{Name: "no-s3-path-style", Familiar: []string{"no-path-style", "no-force-path-style"}, Value: a.pathStyle.flag(false), Usage: "address the bucket in the host name, also with --endpoint-url"},
		{Name: "s3-fips", Familiar: []string{"fips"}, Value: a.fips.flag(true), Usage: "use the FIPS endpoint (s3-fips.REGION.amazonaws.com)",
			Long: "Default: AWS_USE_FIPS_ENDPOINT. Refused with --endpoint-url, where it would select nothing."},
		{Name: "no-s3-fips", Familiar: []string{"no-fips"}, Value: a.fips.flag(false), Usage: "do not use FIPS, also with AWS_USE_FIPS_ENDPOINT"},
		{Name: "s3-dualstack", Familiar: []string{"dualstack"}, Value: a.dualStack.flag(true), Usage: "use the dual-stack (IPv6) endpoint",
			Long: "Default: AWS_USE_DUALSTACK_ENDPOINT. Refused with --endpoint-url, where it would select nothing."},
		{Name: "no-s3-dualstack", Familiar: []string{"no-dualstack"}, Value: a.dualStack.flag(false), Usage: "do not use dual stack, also with AWS_USE_DUALSTACK_ENDPOINT"},
	}
}

// Asks reports whether a flag asks something of a store. One set to false (or
// its --no- form) asks nothing, as report.Validate has it: a source that is in
// no store takes it.
func (a *S3Access) Asks() bool {
	b := *a
	for _, c := range []*choice{&b.pathStyle, &b.fips, &b.dualStack} {
		if !c.on {
			c.set = false
		}
	}
	return b != S3Access{}
}

// Check refuses flags that contradict each other.
func (a *S3Access) Check() error {
	switch {
	case a.Anonymous && a.Profile != "":
		return source.AnonymousConflict("--s3-profile")
	case a.Anonymous && a.CredentialsFile != "":
		return source.AnonymousConflict("--s3-credentials-file")
	}
	return nil
}

// Config is the client configuration a gives, with the AWS CLI's settings
// where no flag was given: its endpoint (client.ConfiguredEndpoint) as
// --endpoint-url, and AWS_USE_FIPS_ENDPOINT and AWS_USE_DUALSTACK_ENDPOINT as
// --s3-fips and --s3-dualstack. FIPS and dual-stack select among AWS's own
// endpoints, so either with a custom endpoint is refused, whichever named
// them. A custom endpoint is asked path-style unless a flag says otherwise.
func (a *S3Access) Config(ctx context.Context) (client.Config, error) {
	c := client.Config{Region: a.Region, Endpoint: a.Endpoint, PathStyle: a.pathStyle.on, FIPS: a.fips.on, DualStack: a.dualStack.on,
		Profile: a.Profile, Anonymous: a.Anonymous, RequestPayer: a.RequestPayer, Trust: a.Trust, CredentialsFile: a.CredentialsFile}
	if err := a.Check(); err != nil {
		return c, err
	}
	endpoint, fips, dualStack := "--endpoint-url", "--s3-fips", "--s3-dualstack"
	if c.Endpoint == "" {
		e, from, err := client.ConfiguredEndpoint(ctx, c.Anonymous, c.Profile, c.CredentialsFile)
		if err != nil {
			return c, err
		}
		if e != "" {
			c.Endpoint, endpoint = e, from
		}
	}
	if !a.fips.set && envTrue("AWS_USE_FIPS_ENDPOINT") {
		c.FIPS, fips = true, "AWS_USE_FIPS_ENDPOINT"
	}
	if !a.dualStack.set && envTrue("AWS_USE_DUALSTACK_ENDPOINT") {
		c.DualStack, dualStack = true, "AWS_USE_DUALSTACK_ENDPOINT"
	}
	switch {
	case c.Endpoint != "" && c.FIPS:
		return c, source.Unsupported(fmt.Errorf("%s has no effect with %s: it selects among AWS's own S3 endpoints", fips, endpoint))
	case c.Endpoint != "" && c.DualStack:
		return c, source.Unsupported(fmt.Errorf("%s has no effect with %s: it selects among AWS's own S3 endpoints", dualStack, endpoint))
	}
	if !a.pathStyle.set && c.Endpoint != "" {
		c.PathStyle = true // Java's default for a custom endpoint
	}
	return c, nil
}

// AcceptTenant makes an s3:// root s3://TENANT:BUCKET[/PREFIX] one that is shown,
// recorded and listed (source.AcceptTenant), where the flags parsed with f give
// the endpoint of a store that has tenants, or the AWS CLI's settings do. It
// runs before the first message or record of a run: until then, and for any
// other root, a colon is taken for a credential's.
func AcceptTenant(f *pflag.FlagSet, root string) {
	flag := func(name string) string {
		if fl := f.Lookup(name); fl != nil {
			return fl.Value.String()
		}
		return ""
	}
	if f.Lookup("endpoint-url") == nil {
		return // it reaches no such store
	}
	scheme, rest, _ := strings.Cut(root, "://")
	bucket, _, _ := strings.Cut(rest, "/")
	if !strings.EqualFold(scheme, "s3") || !source.TenantBucket(bucket) {
		return
	}
	endpoint := flag("endpoint-url")
	if endpoint == "" {
		endpoint, _, _ = client.ConfiguredEndpoint(context.Background(), flag(anonymousFlag) == "true", flag("s3-profile"), flag("s3-credentials-file")) // an error is the run's to report
	}
	_ = source.AcceptTenant(bucket, endpoint) // Lookup refuses one it does not take
}

// envTrue reports whether environment variable v is true, read as the AWS
// SDK reads its switches (in any case).
func envTrue(v string) bool { return strings.EqualFold(os.Getenv(v), "true") }

// GCSAccess is how a bucket of GCS's is reached, as the flags give it. The
// zero GCSAccess is no flag given: Application Default Credentials.
type GCSAccess struct {
	source.Store
	source.Trust
	CredentialsFile string
	UserProject     string
}

// CredentialsFlag is --gcs-credentials-file, filling p.
func CredentialsFlag(p *string) Flag {
	return Flag{Name: "gcs-credentials-file", Familiar: []string{"gcs-credentials"}, Shown: ShownPlace, Value: File(p), Metavar: "FILE",
		Usage: "a service-account or authorized-user JSON file (default: ADC)",
		Long:  "Without it, Application Default Credentials."}
}

// Flags are GCS's own.
func (a *GCSAccess) Flags() []Flag {
	return []Flag{
		CredentialsFlag(&a.CredentialsFile),
		{Name: "gcs-billing-project", Familiar: []string{"gcs-user-project"}, Value: Text(&a.UserProject), Metavar: "NAME",
			Usage: "bill a requester-pays bucket's requests to this project"},
	}
}

// Check refuses flags that contradict each other.
func (a *GCSAccess) Check() error {
	if a.Anonymous && a.CredentialsFile != "" {
		return source.AnonymousConflict("--gcs-credentials-file")
	}
	return nil
}
