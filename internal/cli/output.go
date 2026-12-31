// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/units"
)

// The flags of a command that writes a dataset. swath list and swath import
// both take them from here, so that a flag has one name, value and help on
// the two. A Said argument is what each command says for itself; the rest of
// a flag is this file's.

// Said is what one command says of a flag it shares: the line of the help,
// and what --help adds under it.
type Said struct{ Usage, Long string }

// OutputFlag is -o.
func OutputFlag(p *string, s Said) Flag {
	return Flag{Name: "output", Short: "o", Familiar: []string{"out"}, Shown: ShownPlace, Written: true, Value: Text(p), Metavar: "PATH", Group: GroupOutput,
		Usage: s.Usage, Long: s.Long}
}

// OverwriteFlag is --overwrite.
func OverwriteFlag(p *bool) Flag {
	return Flag{Name: "overwrite", Familiar: []string{"force", "restart"}, Value: Switch(p), Group: GroupOutput,
		Usage: "replace a previous dataset in a local -o"}
}

// WorkDirFlag is --work-dir: where the files go that a run works with and that
// are not the dataset, a listing's and an import's alike.
func WorkDirFlag(p *string) Flag {
	return Flag{Name: "work-dir", Shown: ShownPlace, Written: true, Value: Text(p), Metavar: "DIR", Group: GroupOutput,
		Usage: "the local directory for a run's working files, never the dataset",
		Long: "A listing's lock, journal and spill, or an import's copies of files and spill. " +
			"A dataset directory holds its own, where swath resume looks for them, so swath list takes this with a bucket -o (GCS, S3 or Azure Blob) alone, and needs it there: swath resume DIR continues the run. " +
			"swath import, which is not resumed, takes it with any -o, makes a directory of its own there and removes it at the end; its default is the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). " +
			"Size it for the spill budget and a reserve."}
}

// LocalPathAdvice is how to name the local path that reads as a mistyped URL
// (registry.MistypedURL), for the refusal of one that is not shown as typed. ./
// before one that starts with a slash would name another.
func LocalPathAdvice(path string) string {
	const full = "give its full path"
	if strings.HasPrefix(filepath.ToSlash(path), "/") {
		return "for a local path " + full
	}
	return "for a local path put ./ before it as typed, or " + full
}

// CheckLocal refuses the value of flag, which takes a local path alone, that
// is a URL or was meant for one (registry.MistypedURL), before anything looks
// for a file or directory of its name, or makes one, with whatever secret it
// holds. ./ before it names a local path.
func CheckLocal(flag, path string) error {
	if err := urlForPath(path); err != nil {
		return fmt.Errorf("%s %s: %w", flag, registry.RedactPlace(path), err)
	}
	return nil
}

func urlForPath(path string) error {
	if _, typo := registry.MistypedURL(path); typo {
		return errors.New("want a local path (" + LocalPathAdvice(path) + ")")
	}
	if strings.Contains(path, "://") {
		return errors.New("want a local path")
	}
	return nil
}

// WorkersFlag is --workers.
func WorkersFlag(p *int, s Said) Flag {
	return Flag{Name: "workers", Short: "j", Familiar: []string{"concurrency"}, Value: Count(p, 1), Metavar: "N", Group: GroupPerformance,
		Usage: s.Usage, Long: s.Long}
}

// PartSizeFlag is --part-size.
func PartSizeFlag(p *int64) Flag {
	return Flag{Name: "part-size", Familiar: []string{"parquet-part-size"}, Value: Size(p, 1), Metavar: "SIZE", Default: units.FormatSize(parquetout.DefaultPartSize), Group: GroupPerformance,
		Usage: "target size of a Parquet part",
		Long:  "Smaller parts for readers that load whole parts, larger for fewer files on a very large dataset."}
}

// ReportFlag is --report.
func ReportFlag(p *string, long string) Flag {
	return Flag{Name: "report", Shown: ShownPlace, Written: true, Value: Text(p), Metavar: "FILE", Group: GroupReporting,
		Usage: "write the run report (JSON) to FILE, or - for stdout, at the end", Long: long}
}

// OutputStore is what the --output-* flags fill: how a dataset's bucket is
// reached. They are the destination's own: the source's credentials,
// endpoint and --anonymous never apply to it.
type OutputStore struct{ CredentialsFile, Region, Profile, SAS, Endpoint string }

// Flags are the --output-* flags.
func (s *OutputStore) Flags() []Flag {
	return []Flag{
		{Name: "output-gcs-credentials-file", Shown: ShownPlace, Value: File(&s.CredentialsFile), Metavar: "FILE", Group: GroupOutput,
			Usage: "credentials for a GCS -o (default: Application Default Credentials)",
			Long:  "A service account key or authorized-user JSON, with the read-write scope. The destination's own: the source's credentials and --anonymous never apply to it.", Resumed: "A resumed listing may give another."},
		{Name: "output-s3-region", Familiar: []string{"output-region"}, Value: Text(&s.Region), Metavar: "NAME", Group: GroupOutput,
			Usage: "the region of an S3 -o",
			Long:  "Default: AWS_REGION, AWS_DEFAULT_REGION, the --output-s3-profile's, else us-east-1.", Resumed: "A resumed listing keeps the region resolved."},
		{Name: "output-s3-profile", Familiar: []string{"output-profile"}, Value: Text(&s.Profile), Metavar: "NAME", Group: GroupOutput,
			Usage: "the shared config profile an S3 -o takes credentials (and region) from",
			Long:  "Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS). The destination's own: the source's credentials and --anonymous never apply to it, and its requests are always signed.", Resumed: "A resumed listing may give another."},
		{Name: "output-azure-sas-token", Shown: ShownNever, Value: Text(&s.SAS), Metavar: "TOKEN", Group: GroupOutput,
			Usage: "a shared access signature for an Azure -o; never recorded",
			Long:  "Default: Entra ID (DefaultAzureCredential). The destination's own: the source's SAS, key and --anonymous never apply to it.", Resumed: "A resumed listing needs it again, and may give another."},
		{Name: "output-endpoint-url", Shown: ShownURL, Value: Text(&s.Endpoint), Metavar: "URL", Group: GroupOutput,
			Usage: "the endpoint of a bucket -o (default: the provider's)",
			Long:  "GCS's JSON API base, an S3-compatible endpoint URL, or an Azure blob service base. GCS: as the SDK takes it (https://storage.googleapis.com/storage/v1/). S3: addressed path-style; AWS_ENDPOINT_URL and AWS_ENDPOINT_URL_S3 are never applied to the destination. Azure: the account is its first path segment, as for an emulator (http://127.0.0.1:10000 serves ENDPOINT/ACCOUNT/CONTAINER).", Resumed: "A resumed listing keeps it."},
	}
}

// ForListing is flags as swath list has them: what a resume does with each is
// part of its help.
func ForListing(flags []Flag) []Flag {
	for i, fl := range flags {
		if fl.Resumed != "" {
			flags[i].Long += " " + fl.Resumed
		}
	}
	return flags
}

// DefineAll adds flags to fs, in order, for commands (nil: every command that
// registers them).
func DefineAll(fs *pflag.FlagSet, commands []string, flags ...Flag) {
	for _, fl := range flags {
		fl.Commands = commands
		Define(fs, fl)
	}
}
