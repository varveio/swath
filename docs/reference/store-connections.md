# Object-store connections

Use this lookup for the source connection in this build of Swath. S3, GCS and Azure accept a
custom endpoint. Vercel uses a fixed endpoint and a store token. Each destination has its own
credential and endpoint settings. Choose the [source or destination](../sources/README.md) for its permissions.

## Credentials on every object store

Swath signs or authenticates requests by default. Missing or unloadable credentials stop the
listing with exit 1, cause `auth`. Swath never falls back to unsigned requests. The error names
the credential source and the first line of the cause. Use `-v` for the whole cause.
[Credential errors](../troubleshooting.md#credentials-could-not-be-loaded).

For public access on S3, GCS or Azure, specify `--anonymous`. It sends no credentials, even if
the environment holds them. One warning names the ignored variables. For S3, Swath then reads only the
region and the endpoint URL of your profile, from the shared config file (`~/.aws/config`): a missing
profile, a broken file or anything in `~/.aws/credentials` makes no difference. With a GCS credential file in the environment, the warning reads

<!-- gcs-anonymous-warning:begin -->
```text
swath: warning: --anonymous: ignoring the GCS credentials in the environment (GOOGLE_APPLICATION_CREDENTIALS)
```
<!-- gcs-anonymous-warning:end -->

Pairing anonymous access with an explicit credential is an error. This example exits 2 before
reading a file or sending a request.

<!-- example: conflict -->
```sh
swath list gs://media --anonymous --gcs-credentials-file account.json
```

<!-- example: refusal -->
```text
swath: --anonymous excludes --gcs-credentials-file: anonymous requests carry no credentials
```

Remove the credential option for public access, or remove `--anonymous` to use the credential.
The same conflict applies to `--s3-profile`, `--s3-credentials-file`, `--s3-bearer-token-command`, `--azure-sas-token` and
a SAS in the Azure source URL. The SAS and the S3 token command are the two source flags that
accept secrets. Swath redacts their values as `[redacted]` in the journal, report and terminal.
Supply the secret again on resume.
[Resume credentials](../commands/swath-resume.md#environment).

In the report, `diagnostics.source.stats.credentials` identifies the credential source.
S3, GCS and Azure also report `anonymous`. S3 reports its resolved `region`.

## Endpoints and TLS

`--endpoint-url URL` takes an HTTP or HTTPS URL with a host. User information, query strings
and fragments are refused. An endpoint identifies the run and stays fixed on resume. Custom
endpoints have no request-cost estimate. If nothing has answered and every connection fails
through the unreachable grace period (normally 30 seconds, at most half the stall timeout),
Swath stops with exit 75, cause `unreachable`. Check the address and whether the service is running.
[Unreachable endpoints](../guide/troubleshoot-a-run.md#the-endpoint-cannot-be-reached).

`--ca-bundle FILE` adds PEM certificates to system trust. For a test endpoint,
`--no-verify-ssl` disables certificate checks. Anyone on the path could read or alter the listing.
Swath warns on each such run, including resume, and sets `diagnostics.source.stats.no_verify_ssl`.
The trust settings also apply to S3 STS and SSO and to GCS token exchange. You can change the CA bundle
or TLS choice on resume. Use `--verify-ssl` to undo a recorded override.

`HTTPS_PROXY` (or `https_proxy`) applies to HTTPS, including AWS. `HTTP_PROXY` alone
cannot reach an HTTPS service through a required proxy. `NO_PROXY` bypasses specified hosts.
Loopback is always direct. For S3, `AWS_CA_BUNDLE` supplies trust when `--ca-bundle` is absent.

## Object-store requests

S3, GCS, Azure Blob, Vercel Blob and HDFS share the request options.

| Setting | Default | Effect |
|---|---|---|
| `--request-timeout DURATION` | 30s | Timeout per request. A transient timeout is retried. |
| `--request-rate N` | Uncapped | Limit HTTP attempts per second, including probes and retries. |
| `--no-adaptive-limit` | Adaptive limit enabled | Keep concurrency from being lowered in response to throttling. |

For throttles, timeouts, transient service errors, broken connections and answers that do not parse,
the client makes up to nine attempts in a retry loop. Its randomized exponential backoff starts with a
100 ms ceiling and grows to 5 s. A provider-supplied delay can take longer. When every attempt at a
listing page fails that way, the page normally goes back on the queue and is asked again while the run
lasts, with no limit on how often, after a randomized pause of 1–2 s that doubles each time up to 30–60 s.
Vercel Blob and HDFS are the exceptions for answers that do not parse: once the attempts are spent, the run fails.
So does an HDFS listing no NameNode has answered yet.
Bound a run with `--stall-timeout` and `--max-duration`.
[Watch throttling](../guide/tune-a-run.md#throttling).

For provider implementation details see [S3](../internals/providers/s3.md), [GCS](../internals/providers/gcs.md),
[Azure Blob](../internals/providers/azblob.md), [local filesystems](../internals/providers/local.md) and
the [folder and directory walks](../internals/tree-sources.md).
