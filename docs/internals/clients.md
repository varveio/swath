# The list clients

S3 and Azure Blob each list through a client built on the vendor's SDK service client, while GCS lists directly over the GCS JSON API (`net/http`):
`internal/source/s3/client` over `service/s3` (ListObjectsV2 and ListObjectVersions; HeadObject and HeadBucket for
the library's lookups, [library.md](../library.md)),
`internal/source/gcs/client` directly over GCS's JSON API v1 (`objects.list`, `objects.get`, `buckets.get`), and
`internal/source/azblob/client` over `sdk/storage/azblob` v1.8.3 (List Blobs and Get Account Information; Get Blob
Properties for the library's lookups). Swath keeps what a listing tool must guarantee across all three. The providers above the
clients are described in [providers.md](providers.md) and the page of each provider.

## What the SDK owns

- **Requests.** Building and serializing the call: query parameters, escaping, the request path. S3 also endpoint
  resolution (virtual-hosted and path-style addressing, FIPS and dual-stack hosts, partitions, custom endpoints).
  Each client's [wire snapshot](#wire-snapshots) holds what the SDK sends.
- **Authentication.** S3: the AWS credential chain (environment, shared config and profiles, SSO, web identity and
  STS, IMDS) and SigV4 signing. GCS: Google's credential loading (service-account and authorized-user files,
  Application Default Credentials, the metadata server) and token refresh (`golang.org/x/oauth2`). Azure: Entra ID
  through `DefaultAzureCredential` (environment, workload identity, managed identity, the Azure CLI and Developer CLI
  logins) and Shared Key signing; a SAS is part of the account URL the SDK client is built on.
- **Decoding**, except where a paragraph below says Swath decodes (S3's listing pages) or checks what was decoded.
- **Service-call transport integration.** The SDK sends through the Go HTTP clients Swath supplies;
  [pool construction](#pool-construction) and the Guard below govern those clients.

## What Swath keeps

- **One retry owner.** Every client makes one HTTP request per attempt (`aws.NopRetryer`; GCS direct `net/http`
  makes one request; azcore `MaxRetries: -1`). `objhttp.Do` retries with
  full-jitter backoff, honors a provider-supplied `Retry-After`, admits each attempt through the limiter and
  the request rate, counts attempts, retries, throttles, timeouts and parse failures, and hands an exhausted
  engine listing failure to the engine, whose `Description.Requeue` is `objhttp.Requeue`: only an exhausted
  call with a stored transient signal is requeued, and a library walk (`Policy.FailExhausted`) fails with it instead.
  One page may spend its retries five times on a last answer that is a 200 and does not parse (`ErrSyntax`), in every
  mode, folder walks included: on the fifth the listing ends (exit 1, cause `parse`), resumable where its mode is
  (`objhttp.MalformedRounds`, which each loop that asks for a page keeps until the page is read). A round that ended on
  another transient failure neither counts nor clears the count. Azure's page here is the byte-order adapter's, which
  can take several requests, all sent again. Its namespace probe is not a page and has no such end. Provider admission runs before the engine exists and
  can refuse instead; see [Azure admission](providers/azblob.md#provider-implementation). A nil
  requeue predicate does not authorize requeue. The counted unit is an application attempt: `net/http` may replay an idempotent GET on a reused connection below it.
- **A run in which nothing answers stops early.** The command arms one fail-fast for the run
  (`source.ArmUnreachable`, process-wide like the watch). While nothing in the run has answered, an attempt whose
  connection failed deterministically (`source.Unreachable`: refused, the host not found, no route to the network
  or host, or, with Go's own resolver on Linux, to the last name server asked) is retried as any transport failure until
  `source.UnreachableGrace` (30 s, at most half an explicit `--stall-timeout`) has passed since the run's first such failure; then the failure is final, class
  `unreachable` (`source.ErrUnreachable`), naming the endpoint's scheme and host and the cause, and the command
  stops the run as stuck early: exit 75, cause `unreachable`. A journal without parts is then removed with the
  run's work files (`runJournal.discardUnanswered`: nothing was listed, so the corrected command runs on the same
  output); one with parts stays, resumable. Any answer, from
  any client, turns it off for the rest of the run: the Guard records it as soon as a response's headers arrive,
  whatever the status and however slowly the body follows, and also a failure that is not deterministic (a
  timeout, a cut connection). A client first used later (a destination, a token endpoint) is then retried to the
  stall timeout as before, and so is an endpoint that answered once and then refuses. A credential failure never
  counts: its endpoint is not the one listed. The state is one atomic: an answer and the expiry both move it by
  compare-and-swap, so no caller stops the run once an answer is recorded, and once off it costs one atomic load.
  A refused certificate needs no grace: it is never retried. The counters `unreachable.attempts` and
  `unreachable.stops` show whether it engaged (`TestUnreachableEndpoint`, `TestUnreachableLeavesNoRun`,
  `TestUnreachableGraceRecovers`, `TestUnreachableAfterAnswer`, `TestUnreachableRunWide`,
  `TestUnreachableSlowAnswer`, `TestUnreachableAnswerRace`, `TestUnreachableStates`).
- **Credentials before the attempt.** Credentials and bearer tokens are fetched, and waited for under the attempt's
  deadline (all waiters sharing one outstanding call, `tokensource.Shared`), before an attempt is counted: a
  credential failure is a `*objhttp.CredentialError` (class `auth`, or retried when transient) and no request is
  sent. Azure's Entra token goes in as a request header, never through azcore's bearer policy and its 401
  challenge re-send (`TestBearer`).
- **Explicit anonymity.** Requests go unsigned only with `--anonymous`. Without it, credentials the SDK's chain does
  not find or cannot load stop the run before listing; Swath never falls back to anonymous
  requests. Credential failures have class `auth`, during Azure namespace admission too: admission
  returns the `CredentialError` as it is, before any fallback that could read as a namespace it cannot
  establish (`TestAdmissionKeepsCredentialFailure`). Provider-specific diagnostics describe the credential source. The command shows a
  credential failure that will not pass (`CredentialRefused`) as one line: its source (`CredentialSource`) and
  the first line of its cause that is not blank (lines end at `\n` or `\r`), capped at 200 characters, control
  characters in either escaped (`\n`). It advises `--anonymous` only when the SDK's own search failed with
  nothing configured (`CredentialError.Discovered`, refreshes of what it found included: S3's default chain with
  no profile, no keys in the environment and no bearer token command; GCS Application Default Credentials;
  Azure's `DefaultAzureCredential`), never for a configured credential (keys in the environment, a profile by
  `--s3-profile` or `AWS_PROFILE`, a bearer token command, a SAS or shared key, a GCS credentials file) or an
  AWS configuration that does not load. The rest of
  the cause, which can be an SDK's chain report or a token endpoint's HTML body, is left to the outcome's
  message: stderr shows it only with `-v`, the report always. The typed error, its chain, class and exit code
  are unchanged; transient credential failures and the service's refusals print whole (`TestPublicBucketHint`,
  `TestCredentialLine`, `TestCredentialRefusalShown`).
- **`objhttp.Guard`**, an `http.RoundTripper` below each SDK client: it accepts 2xx bodies of at most
  16 MiB for S3/GCS or 64 MiB for Azure, then invokes provider-specific validation before passing the
  body upward. These are accepted-body byte limits, not memory limits: the buffer can have spare
  capacity (and grow while reading up to cap + 1 bytes), and decoded rows and strings allocate separately.
  Bodies and decoded pages sit outside the engine's row budget; worker calls and concurrent seed/probe
  calls each hold their own allocations. An Azure body past its cap is a terminal refusal (`ErrBodyCap`),
  with no page-size reduction. Non-2xx bodies are truncated to 64 KiB for diagnostics. A cut non-2xx
  keeps its status and bytes read; a cut 2xx is a retryable connection failure. The original body is
  closed once on every path. The response goes up with its `Content-Length` set to the bytes read, except a HEAD
  answer's, which describes the object and goes up unchanged. Guard failures are `*GuardError`, recovered through `objhttp.Cause`,
  so the wrapping `url.Error` is never mistaken for a retryable connection failure.
  Guard validation is only part of page validation: S3 scans its captured listing body after the SDK
  call; GCS decodes its captured JSON body directly, then maps and validates rows; Azure checks the XML or Arrow envelope in the
  Guard (by `Content-Type`: `Validate` sees the status, headers and body), then checks and maps the SDK result.
  Malformed-page failures can therefore occur after the
  Guard delivers status 200. A captured 200 does not certify a valid listing page.
- **Redirects are answers**, never followed, also through a supplied HTTP client: the resume identity freezes where
  requests go. Azure drops the `Location` header before `net/http` sees it, so a malformed one never reaches an
  error.
- **The transport pool** (`objhttp.Pool`): see [pool construction](#pool-construction). S3 takes one client;
  GCS rotates pooled HTTP clients and Azure rotates its SDK services.
- **Secret-safe diagnostics.** [Endpoint validation](#endpoint-validation) refuses credential-bearing
  endpoint URLs before they can be recorded. `registry.RedactArgv`, shared by the command and listing,
  replaces every URL flag declared by the shared flag groups and the providers (`registry.FlagGroup.URLs`,
  `registry.Factory.URLs`: `--endpoint-url`, `--hdfs-namenode`) with `[redacted]` unless it is an `http` or `https` URL without user information, `?` or `#`,
  in either argument spelling. Clean values are kept for resume. This also protects failure reports
  and recorded arguments supplied to listing (`command` `TestEndpointUserinfoReports`,
  `TestEndpointQuerySecrecy`; `TestURLWithoutSchemeSecrecy`; `registry` `TestRedactEndpointArgv`). User information, queries and
  fragments in a root authority are refused before provider dispatch and redacted even on refusal. Clean roots, buckets and endpoints
  remain in diagnostics. Provider parse errors use `source.RedactRoot` to hide an unsafe authority;
  Azure also keeps its SAS redaction. Diagnostic reads of older journals redact
  endpoint fields and recorded arguments again. Endpoint and source mismatch errors keep both values,
  replacing each credential-bearing value with `[redacted]`; clean values are shown unchanged.
  Display redaction leaves the journal on disk and identity comparison unchanged.
  The SAS is scrubbed by parameter name from every error's code and message, 400 query echoes and SDK decoder
  errors included (`TestSASRedacted`, `TestScrubSASParameters`, `TestRedactedRefusal`). `objhttp.ShownQuery` shows a
  request's query in the request log and in a 400's error alike: the listing's own parameters, and `[redacted]` for
  any other, the continuation token included. `objhttp.ShownURL` does so for the URL a transport failure names, and
  `objhttp.HideParam` takes the token out of a service's message that repeats the request. `tokensource` leaves the stderr of `--s3-bearer-token-command` out of its error. The SDKs' own logs, which quote request headers or URLs, are off: S3 gives its
  client a logger that discards everything (`logging.Nop`), GCS emits no SDK debug logs (`gcs/client` `TestSDKLogsNothing`), and the command turns azcore's off at startup
  (`TestAzureSDKLogSuppressed`).
- **Identity and admission.** The resume identity is the inputs the listing was asked with (bucket or container,
  prefix, endpoint, region, addressing flags), not a resolver's route; each provider page lists its fields.
  Admission (S3's directory-bucket refusal, Azure's flat-namespace check) is the provider's.

**The failure vocabulary.** `objhttp.Normalize` computes one `*objhttp.Failure` per failed attempt, reachable
through `errors.As`: transient, throttle and timeout signals, the HTTP status, the provider's code or reason, and a
cause that has passed the provider's redaction boundary. The shared vocabulary lives in `objhttp`, including
`Counters`, `CredentialError`, `ExhaustedError`, `ErrSyntax` and `ErrInvalidPage`; clients do not re-export it.
`objhttp.Label` supplies the factory's report label (`ClassOther` becomes an empty label). Admission, counters, the limiter, retry, reporting and the
engine's requeue consume that value; exhaustion wraps it, and `errors.Is` still reaches the cancellation and
invalid-page sentinels. The report's diagnostic labels are `auth`, `access_denied`, `not_found` (the bucket or container
only: S3 `NoSuchBucket`, GCS's 404 `notFound` to objects.list, Azure `ContainerNotFound`), `region_redirect` (S3 named the bucket's region in a redirect), `throttle`, `timeout`,
`parse`, `unsupported` and `unreachable` (the fail-fast above), the ones [the run report](../reference/run-report.md) documents; other errors keep their status and code
without a label. Each provider's `Failure` method in its `classify.go` produces the signals from status and code,
held by the shared contract `objhttptest.Contract` that every client passes (`TestRetryContract`).

**The User-Agent.** Swath's product token (`buildinfo.UserAgent`, `swath/<version>`) comes first; S3 and Azure follow it with the SDK's own
string (S3 through a build middleware inserted after the SDK's, Azure through azcore's telemetry policy
`TelemetryOptions.ApplicationID`, which azcore cuts to 24 bytes; a development token is 23), while GCS's direct HTTP client sends `buildinfo.UserAgent` alone. `TestUserAgent`,
`TestCredentialsAndHeaders` and `TestServiceVersionPinned` pin it.

## Endpoint validation

S3, GCS and Azure Blob clients call `objhttp.ParseEndpoint` before using a custom endpoint. It accepts
an `http` or `https` URL with a host, without user information or any literal `?` or `#`,
including empty query and fragment delimiters. Refusals name the rule and accepted form and
never include the endpoint value or the URL parser's error, which can quote credentials.
`TestParseEndpoint` and each client's `TestEndpointSecrecy` pin this boundary.

The shared check returns the parsed URL unchanged; each provider owns paths and normalization.
S3 passes the original string to its SDK, GCS adds its trailing slash and refuses URI-template
braces ([GCS paths](providers/gcs.md#provider-implementation)), and Azure appends the account
segment to a custom endpoint ([Azure endpoints](providers/azblob.md#provider-implementation)).

## Retry policy and accounting

Every client `Config` embeds `objhttp.Retry`: maximum attempts (default 9), base backoff (100 ms), maximum
backoff (5 s), limiter and request-rate cap. Request timeout is separate; constructors use
`source.DefaultRequestTimeout` (30 s) when it is unset. A built client embeds `*objhttp.Meter`, made by
`NewMeter(cfg.Retry)`, which applies retry defaults and owns `Retry` plus the atomic `Tally Counters`.
Do not copy a used meter. Clients pass `Retry` to `objhttp.Do` and `&Tally` to attempt accounting;
`Answered()`, `Live() source.Requests` and `Counters() objhttp.Counts` read that same account. `Live` adds the
limiter's current limit, and `Counters` adds limiter and rate activity. Retry-loop `retries` and
`timeouts` include failures during credential waits, before HTTP accounting starts; either can
increase while `attempts` remains zero.

`objhttp.Activity` observes optional `Counters`, `Live` and `Answered` methods on the chosen client, whether
built or supplied. It owns no retry policy or counters. Providers embed `objhttp.Observe(client)` and use
`Activity.Store(set, first)` in their `Stats` method; an unsupported observation reads zero and does not
store counters. Pool-size and Azure capped-wait probes, counter order and JSON report structs stay
provider-owned.

`source.SetWatch` installs one process-wide `source.Watch`, which the command sets for a run (the command
imports no provider package): every objhttp Guard reports each round trip to its `Exchange` (method, URL,
status or transport error, latency with the body read), and `objhttp.Do` each failed attempt to `Failed` (the
normalized `Failure`'s class, status, code and cause, retried with its wait, or the last, and the URL of the
request it sent: `Do` hands each attempt a context, which the attempt sends on, and the Guard records the
request's URL there). The
command's request log (`-vv`, `-vvv`) and its persistent-failure warning read them; the URL's query is the
reader's to redact. Both are called on the request path and must return promptly (the command's stderr
writes are bounded); without a watch they cost one atomic load.

## Token waits

`objhttp.WaitToken(ctx, ts, source, timeout, transient)` waits on `*tokensource.Shared` for GCS and Azure.
A nil source needs no token. It returns `*objhttp.CredentialError` on failure, before a listing request is
sent or counted. A wait whose context ends is transient and timed out; another error uses the provider's
transient predicate and records a wrapped deadline as a timeout. The retry loop gives caller cancellation
precedence over a credential-internal deadline. `objhttp.TransientStatus` shares only the credential HTTP
predicate (status at least 500, 408 or 429); SDK error inspection and precedence stay in each client.
S3 retains its AWS retrieval and signing path and its bearer-header wrapper.

`tokensource.NewShared(src)` coalesces concurrent refreshes and caches tokens with `oauth2.ReuseTokenSource`.
A source that already caches keeps its expiry margin. Canceling a wait leaves the one refresh running, so
later waiters join it and no second refresh starts. The source's own exchange lifetime is separate from the
attempt's wait; the [GCS provider page](providers/gcs.md) describes metadata refresh's timeout boundary.

## Capture timing

One `objhttp.Capture`, installed by `WithCapture`, belongs to one attempt and is never shared across
goroutines. The Guard copies `URL` before sending, even when no response is delivered. `Status` and `Header`
mean a response delivered upward through the Guard: they are set only after the body is bounded and a 2xx
body passes validation. A body-read or validation failure therefore leaves status zero even if raw response
headers arrived. This distinction keeps GCS body-deadline classification and Azure decoder-refusal detection
aligned with what the SDK received. A non-2xx with a cut body is still delivered and retains its status.
`Body` holds the 2xx bytes accepted by the Guard; `Replace`, when set by validation's owner, is the minimal envelope the
SDK decodes instead. `TestCaptureDelivery` and `TestCaptureWithoutAnswer` in `source/objhttp` pin the timing.

GCS uses the capture directly for error bodies and success status. Azure retains its per-attempt `sent` state
for a scrubbed URL and decoder checks; S3 uses `Body` / `Replace` for its scanner.
The captured URL is not a diagnostic redaction boundary: each client must sanitize it before retaining it
in an error.

## Pool construction

`objhttp.Pool(workers, supplied, trust, wrap)` returns HTTP clients. With no supplied client it clones
`http.DefaultTransport` for each, retains the clone's TLS settings and sets `ClientSessionCache` on its TLS
configuration, and with `trust` (`source.Trust.Config`: `--ca-bundle`'s roots, or `--no-verify-ssl`) the roots
and whether they are verified; a supplied client keeps its own TLS settings. Transports share that cache, set `MaxIdleConns` to 0 (no global idle cap) and
`MaxIdleConnsPerHost` to 1,024. The size is `ceil(workers/16)`, clamped to 1..8: below a server's HTTP/2
stream limit a single transport uses one connection. S3 calls `Pool(1, ...)[0]`; GCS rotates pooled HTTP
clients; Azure rotates corresponding service and HTTP-client slices. Selection stays provider-owned.

With a supplied HTTP client the pool is one copy of it, preserving its timeout and transport (the default
transport when nil) and leaving the original unchanged. Every returned client refuses redirects. Each
provider installs its Guard and SDK client over the returned transport; Azure also removes `Location`
before `net/http` can parse it. GCS and Azure report `transport.pool_size`.

## Request admission

All three object-store providers build `objhttp.Admission.New(workers)` for their own clients, beside the
engine's `keyrange.Policy`. The CLI enables the adaptive limiter by default (`--no-adaptive-limit` disables
it); a library caller's zero `Admission` leaves it off. A supplied listing client owns its admission.
`Admission.Off` supplies feature states for reporting; the range engine does not admit HTTP requests.
Namespace admission (for example Azure's flat-namespace check) is a separate provider decision.

`objhttp.Do` takes a limiter permit, then a rate token, before invoking each attempt: data pages, seed and
structure probes, retries and requeues all use it. It releases the permit however the attempt ends, including
a panic, and holds none during backoff. Lowering the limit stops new grants until in-flight attempts drain;
it does not cancel requests already sent. Admission waits are excluded from latency samples.

The limiter starts at the worker count. Its window has `clamp(4 * workers, 256, 4096)` slots, recording usable
successes and throttle answers to attempts sent since the last cut. Unfilled slots count as successes.
A throttle at or above 15 % of the window multiplies the limit by 0.7, floored at 1, and clears the window.
A cut due at the floor changes neither the window nor its cut timestamp (`limiter.floor_throttles`).
Answers to attempts sent before the cut cannot cut again (`limiter.cuts_suppressed.round_trip`); a throttle
below the threshold is tolerated (`limiter.cuts_suppressed.tolerated`).

On successful answers, growth adds one permit at most once per second, up to the worker count, while the
window is below 7.5 % throttles and has filled since a cut, or after 10 s with no throttle answer.
Three attempt timeouts in the 10 s timeout window freeze growth. An EWMA of successful attempt latency
above twice its rolling-minimum baseline also freezes growth; the baseline re-floors every minute. During
a latency freeze a +1 valve step is allowed at most every 30 s with more than `max(1, limit/32)` successes
in that valve window. Timeouts end slow start and hold growth; they do not lower the limit.

`swath diag list --adaptive-limit-slow-start` starts at `min(4, workers)` and doubles at paced growth steps until
the worker count, the first cut or an attempt timeout. A tolerated throttle does not end the ramp, and the
latency valve remains +1. Slow start is off by default. Counters `limiter.*` and
`slow_start.{doubles,ramp_ns,end_limit}` distinguish engagement and brakes; feature `slow_start` distinguishes
a disabled ramp from an enabled one that did not engage.

`objhttp.Rate` (`--request-rate N`, disabled by default) reserves tokens `1/N` seconds apart,
with one token immediately available. Actual sends can bunch when a caller is delayed after its
reservation by scheduling. A canceled wait returns its reservation only if no later reservation
exists. `rate.*` and feature `request_rate` report it.
Azure parses `Retry-After` and caps it at the request timeout; `Do` takes the larger of that wait and its
jittered backoff for the receiving call. It does not pause the limiter or other callers. S3 and GCS do not
extract `Retry-After`.

The tuning evidence is S3-shaped synthetic listings and the simulated streams in `objhttp/limiter_test.go`:
`TestLimiterToleratesRandomThrottles` covers random 1 % and 5 % backgrounds, and
`TestLimiterPlateausUnderRateCap` covers rate caps. It does not establish fit for live S3, GCS or Azure
throttling. [Issue 385](https://github.com/varveio/swath/issues/385) tracks per-provider validation and tuning
gaps; its candidate rules are not implemented. Each provider page describes the signals it feeds this shared
controller.

## S3 decoding

Swath's scanner (`xml.go`) is the only decoder of listing pages. The Guard captures the bounded body
(`objhttp.Capture`) and the SDK decodes a minimal replacement envelope in its place. The scanner is kept for two
measured reasons: through the same SDK stack, over a 1,000-object page with URL-encoded keys, the SDK's decoder
cost about 14 µs per object and about 102,000 allocations per page, the scanner about 1.8 µs and about 400
([measurements](measurements.md#sdk-backed-clients-2026-11-09); the scanner's cost was cut by about 40 % since,
[S3 scanner cost](measurements.md#s3-scanner-cost-2026-11-11)); and a versioned listing needs `<Version>` and
`<DeleteMarker>` entries in wire order, which the SDK's two arrays cannot give back
(`TestStockSDKLosesVersionsOrder`, `TestVersionsKeepWireOrder`). The scanner reads the operation's own root element
and refuses anything else, so an empty body or another operation's envelope is a parse failure; it allocates per
page, not per object; keys, prefixes and the versions `NextKeyMarker` are requested with `encoding-type=url` and
decoded once. The `NextKeyMarker` is kept as sent and decoded beside it, and the listing settles which is the key
(`keyMarker`, [S3 provider](providers/s3.md#support-and-differences); LocalStack sends the raw key). The echoed
`Prefix`, `KeyMarker` and `StartAfter` are not read (Ceph RGW sends them unencoded); continuation tokens and version
IDs are kept verbatim. A key or prefix that does not decode is an invalid page, not a parse failure: asking again returns
the same page. A truncated versions page without a `NextKeyMarker` is an invalid page.
`TestScannerConformsToSDKDecoder` holds it to the SDK's own decoder, field by field, on a fake bucket and on every
captured body. The Guard's validation therefore checks only the status: a 2xx other than 200 is an answer, read
through its `<Error>` body's code, else the status text, and an error's `Message` carries the status text when the
body has none. The request is the SDK's, signed with the SDK's clock and payload hash; there is no clock-skew
correction, because the SDK's retry path is off. A FIPS region alias (`fips-us-east-1`, `us-east-1-fips`) resolves as
the SDK resolves it, to the region's FIPS host; the identity records the region as given.

## GCS decoding

Swath's direct JSON API client decodes the page into its wire structs and checks every field (accepting both GCS's quoted decimal strings and bare JSON integers for `size`, `generation`, and `metageneration`, so emulators work too). The Guard's validation rejects a 200 that
carries a top-level `error` member (`"error": null` included); a body is
parsed for that only when it can hold one (a backslash, or `"error"` in any letter case). The decoded page must
have `kind == "storage#objects"` (the fields selector, sent on Google's endpoint only, starts with `kind`, so an
empty listing names it too): a `{}` body is a parse failure, not an empty page. Every item must be present; a size
that does not fit `int64`, a negative size, a `null` item and a time that is not RFC 3339 are parse failures. Times
become Unix microseconds and generations stay exact (`TestTimeDeleted`, the captured generation mappings). The
endpoint is `client.Endpoint`'s one normalization, which the identity records: a literal trailing slash added,
escapes kept, a URI-template brace refused ([providers/gcs.md](providers/gcs.md)).

## Azure decoding and requests

Both listing pagers name `ResponseFormat` Arrow. The SDK then sends
`Accept: application/vnd.apache.arrow.stream,application/xml` and decodes a 200 as Arrow when its `Content-Type`
starts with `application/vnd.apache.arrow.stream`, as XML otherwise. Azure answers Arrow where the account has Arrow
listings and XML where it does not (a hierarchical namespace, Azurite, the replay server); its documentation
says eligibility can change between requests. Swath has no option for it: the format is the service's choice,
and each valid page counts as `list_format.arrow_pages` or `list_format.xml_pages`, with its items.

The SDK's decoder reads the page, and the Guard's validation checks the envelope first, in the format the
`Content-Type` names. The XML decoder reads an empty body, any root element, or a listing holding an `<Error>` as an
empty final page: an XML listing's 200 must have `EnumerationResults` as its root, nothing but whitespace after it,
and no `Error` element in it; the decoded page must hold `Blobs`. The Arrow decoder (`parseArrowStream`) takes the
end of the body for the end of the stream, so a stream cut after a record batch reads as a whole page with the
schema's `NextMarker`, and a schema without `NextMarker` as a final page; an empty body, a stream cut inside a
message and a body that is not Arrow fail it. It finds each column it maps by name and type assertion, so a column
of any other physical type (a dictionary-encoded `AccessTier` or `ResourceType`, say) reads as nulls: blank
properties, and with `ResourceType` prefixes listed as blobs. An Arrow listing must therefore read without error
(the batches are read once, not converted), its schema metadata must hold `NextMarker` and `NumberOfRecords`,
Azure's documented listing metadata, its batches must hold `NumberOfRecords` rows (`TestArrowEnvelope`), and each
column behind what Swath writes must have a type the SDK's resolver for it reads (`client.arrowColumns`: utf8
`Name`, `ResourceType`, `Etag`, `Content-MD5`, `Content-Type`, `BlobType` and `AccessTier`; uint64 or int64
`Content-Length`; timestamp `Last-Modified` and `Creation-Time`). These are the fields the
conversion reads, and `ResourceType`, which sorts prefixes from blobs. `TestArrowColumnTypes` reads a page holding
every one of them through `listOnce` and the SDK's decoder and compares the values listed: in Azure's types, with an
int64 length, with both times in each timestamp unit (truncated to microseconds), with optional values null, and
with only `Name` and `ResourceType` present. It also refuses each of them in an incompatible type (a large-utf8 or
dictionary string, an int32 or utf8 length, an int64 or utf8 time). Every other column may have any type, mapped
by the SDK or not: Swath never reads it, so a type change there (to `LeaseState` or `Metadata`, say) does not fail a
listing (also `TestArrowColumnTypes`). Azure sends these types today (a live 4,983-row page: utf8 strings, timestamp[s] times, uint64 `Content-Length`, bool
flags, one batch, all-null columns left out). A refused envelope is a parse failure, retried. Names are checked for UTF-8. A hierarchy page comes back from the SDK as two arrays, blobs and
prefixes; both are in wire (UTF-16 code-unit) order and no name is in both, so merging them with
`utf16order.Compare` restores the one sequence the byte-order adapter needs (`TestWireOrder`, `TestMergeOrder`); a
page out of order across the two kinds is merged into order and not detected, one out of order within a kind
still is (`ListOutput.Validate`). An Arrow hierarchy page is one sequence whose rows carry `ResourceType`
`blobprefix` or `blob`; the SDK splits it into the same two arrays, each in order, and the merge restores it. A
recorded Arrow page and the XML page of the same listing, flat and hierarchy, convert to the same `ListOutput`
(`TestArrowEquivalence`). One per-call policy, `pin`, runs before azcore's signing policy and sets what
azblob cannot: `x-ms-version` to the pinned `client.Version` (the SDK sends its own default and refuses
`ClientOptions.APIVersion`, `TestServiceVersionPinned`). Get Account Information sends no `Accept`, and Swath reads
its header only. `startFrom`, `marker` and `prefix` are the SDK's
own options (`TestStartFromSent`). Its [wire snapshot](#wire-snapshots) covers anonymous, SAS, Shared Key and
Entra ID requests. No `x-ms-client-request-id` is sent, and an attempt's in-flight time includes the SDK's decoding.

The SDK's readings, each pinned by `TestSDKDecoding`: an `Encoded` name is percent-decoded with query semantics (a
literal `+` reads as a space; Azure sends `+` as `%2B`, and every captured `Encoded` name escapes every reserved
byte), and a malformed escape is a parse failure, retried; a root element with a namespace is refused, a second
`Blobs` is not, an XML comment after the root is; any malformed date property, not only the three a row keeps,
fails the page, as does a malformed `Date` header on a listing.

`AccountInfo` goes through the SDK and reads `x-ms-is-hns-enabled` from the header as sent: exactly `true` or
`false`, anything else unknown (the SDK's own reading would take `0` for flat; `TestAccountInfoExact`).
`NamespaceInfo`, for anonymous admission, is Swath's own HEAD (Filesystem Get Properties) on the account's Data Lake
host, which azblob does not have, reading `x-ms-namespace-enabled`; an endpoint other than
`https://ACCOUNT.blob.core.windows.net` has no such host, and with Shared Key it is not asked (`ErrNoDFSEndpoint`).
In both a refusal or a missing header is an error, never "flat". If both checks fail, admission wraps both
causes, preserving credential refusal and the command's `--anonymous` hint (`TestPublicBucketHint`). The error
code of a non-2xx answer is `x-ms-error-code` when present; otherwise Swath decodes the bounded XML body's
`Code`, including CDATA and XML character/entity references, falling back to azcore's `ResponseError.ErrorCode`
(which also accepts JSON). The header always takes precedence (`TestScriptedAnswers`). Both the code and the
XML message are scrubbed of the SAS by parameter name before storage; the stored code is then capped at 64 KiB
(`TestSASRedacted`). `NamespaceInfo`'s HEAD has no body: its code is the header's.
`AuthenticationFailed` arrives as a 403 and `ServerBusy` as a 503, so
the code decides before the status, and a 500 is retried only when it is `OperationTimedOut` or `InternalError`.

## Wire snapshots

The SDKs own serialization, so an SDK update can change a request without changing Swath's code. Each client's
`TestWireSnapshot` renders every request shape it sends to its `testdata/wire.txt` (`objhttptest.Request`): the
method, the origin it was addressed to and the escaped path, every query parameter as sent, in order and with
duplicates, every header value and the body's length. The client's semantic request tests stay beside it and say
what a request must carry; the snapshot shows anything else that moves.

- **S3** records requests as they reach the transport below the Guard, with the headers that were signed:
  anonymous, an access key and a session's credentials (with requester pays) from the environment, and a bearer
  token; virtual-hosted on AWS's endpoint, path-style, and on a custom endpoint; `ListObjectsV2` with no options,
  with every option and continuing, and `ListObjectVersions` with no options and with every option. A SigV4
  signature is checked with the SDK's own signer before it is replaced; the signing scope, the signed-header names
  and the session token stay. The query's escaping differs by signing: unsigned requests send a space as `+`,
  signed ones as `%20`, the SigV4 canonical form.
- **GCS** records what its test server receives, the origin from the transport: anonymous and with a fixed token,
  on Google's endpoint with and without a billed project and on a custom endpoint (no fields selector); live and
  generations listings, each with no options and with every option.
- **Azure** records what its test server receives: anonymous, SAS, Shared Key and Entra ID; flat and hierarchy
  listings with no options and with every option, Get Account Information and the Data Lake HEAD. Shared Key
  signatures are checked independently of the SDK before they are replaced.

Only volatile text is replaced by its form: dates, S3's invocation ID, signatures, and the SDK, language and
platform versions in `User-Agent` and `X-Goog-Api-Client`. A difference fails with the first differing line and
the whole new rendering. It is drift for review: when the semantic tests still pass and the change is intended,
the file is replaced with the new rendering by hand.

## Measurements

CPU per object, allocations, binary sizes and whole-process comparisons are recorded in
[measurements.md](measurements.md#client-cpu-per-object-and-binary-size) and its
[2026-11-09 section](measurements.md#sdk-backed-clients-2026-11-09).

## Vercel Blob requests

`internal/source/vercel/client` is a native Go listing client: the official Blob SDKs
are TypeScript and Python. It sends folded list GETs to the fixed Vercel endpoint,
with API version 13 and store-token authentication, through the shared HTTP guard,
retry and activity plumbing. The provider checks the token's store identity against
the requested root before listing. No endpoint override, anonymous listing or OIDC
is exposed. The [source page](../sources/vercel.md) owns the user contract.

The client validates the JSON envelope and each pathname, size, timestamp and cursor;
malformed successful responses cannot become empty inventories. The generic delimited
reader validates folder structure and cursor progress and sorts complete folders.
