# Writing a manual package

Find your path, kind, model and source sections in the [rework plan](manual-rework-plan.md).
Read the [writing guide](../../style.md) and follow the reviewed page for your kind.
Compare the rewrite with the old page. Account for each contract, diagnostic, recovery
command, caveat and tracking issue. Stop cutting when the kind limit is met and the
reader has what they need. Never cut further just to reach a planning target.

## Add the page

Create the Markdown at its planned path under `docs/`. The [manifest](../../manual-pages.tsv)
already admits that path to both gates when its file appears. For an unplanned path,
request a row from the integrator with the path, navigation group, kind and reader’s job.
Keep a page’s active allowance in `docs/testdata/allowances/<page>.tsv`. Lower existing
counts as the page shrinks and delete satisfied rows. Delete the file when empty.

If a section’s owner has yet to take it, park the intact material at the foot under
`## To move: <path>`, naming its destination in the manifest. Keep old IDs with their
passages and use smaller headings underneath. Hand the passage to its writer when the
destination lands. All parking must be empty by cutover, when all planned pages have landed.

## Check the example

Give each new or changed fence a page-unique marker immediately above it, for example
`<!-- example: save -->`. Create `docs/examples/testdata/pages/<page>.json`, mirroring the
Markdown path and replacing its extension. Put setup, the runtime requirement and exact
expectations there. Keep the displayed command in the page. Connect a separate output
with `from` and `stream`. Run independent examples from a fresh fixture. Use `continue`
for successive steps on one listing. Compare the full output, including headers,
warnings and exit status. Retire migrated fingerprints from your page fixture.

For generated blocks, keep the bounding markers and name the exact producer comparison.
For a historical command, cite a dated, digest-pinned receipt. For a Go excerpt, name its
executable Example. The [fixture conventions](../../examples/testdata/README.md) give working
cases and runtime owners. Copy evidence numbers, units, dates, scope and caveats together.
Check shortened flags and messages against the implementation and refusal tests. Preserve
every refusal and exit status, including protected operands, exceptions and differences
between quiet and normal output.

## Preserve a bookmark

Check the [route ledger](../../testdata/legacy-routes.tsv). Keep the old URL and fragment
usable. Put an explicit `<a id="old-id"></a>` beside the relevant passage when a heading
changes. At a moved passage’s old address, retain the ID and a link to the published
destination. Send the integrator the old route, new route and visible heading. If the old
page belongs to another writer, send them the pointer request.

## Hand off

Run `go test -count=1 ./docs/...` and `scripts/ci/go-docs-tests.sh`. Check the rendered
page and its bookmarks. Give the integrator the paths ready to publish, the fingerprints
retired and the allowances reduced. Request each route, inbound link or shared edit with
its path, proposed change and reason.

Writers edit their assigned pages, page fixtures and active allowance files. Leave
`docs/manual-pages.tsv`, `docs/testdata/legacy-routes.tsv`, `docs/testdata/manual-allowances.baseline.tsv`
and `docs/examples/testdata/legacy-baseline.tsv` to the integrator. The integrator also
owns the shared Go harness, writing guide, site navigation and CI. Send changes to
another package’s generators or tests to its owner.
