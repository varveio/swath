# Summarize a walk

Use `reader/du` to total entries you receive from a live or saved walk, then use `reader/du/tree` to draw a bounded view. Both packages are experimental. The tally reads no source and imports no other Swath package except `reader/listing`. The CLI uses the tree renderer and has its own accumulator.

<a id="sum-a-walk-as-du-does"></a>

## 1. Choose the prefixes

Pass `du.New` the root (`""`) or directory keys ending in `/`. Prefixes may nest and must be distinct. In the example, a held directory contains one four-byte file under `logs/`. Create a tally for the root and for `logs/`. A local root walk omits the root directory’s own row. Read its allocated bytes from the handle and feed a `KindDir` with an empty key if you want those blocks in the total.

<!-- example: tally -->
```go
tally, err := du.New(du.Options{Prefixes: []string{"", "logs/"}})
if err != nil {
	panic(err)
}
facts, err := local.ReadRootFacts(ctx, root)
if err != nil {
	panic(err)
}
if err := tally.Add([]listing.Entry{{Kind: listing.KindDir, AllocatedBytes: facts.AllocatedBytes}}); err != nil {
	panic(err)
}
```

## 2. Add the entries and check coverage

<!-- example: add -->
```go
summary, err := src.Walk(ctx, listing.WalkRequest{}, func(b listing.WalkBatch) error {
	return tally.Add(b.Entries)
})
if err != nil {
	panic(err)
}
fmt.Println("complete:", summary.Complete)
for _, t := range tally.Result() {
	fmt.Printf("%q: %d file, %d apparent bytes\n", t.Prefix, t.Files, t.Size)
}
```

Check the walk error and summary even when `Result` returns totals. Results follow the requested prefix order. Within each prefix the tally counts an identifiable hard-linked file once and includes directory blocks. It can count the same file once in each of two prefixes that contain its names. Add is all-or-none per batch and keeps nothing borrowed. An overflow, invalid entry or hard-link identity limit fails that and every later add. [Tally contract](../../reader/README.md#the-du-tally)

On a stable, acyclic traversal, `Allocated` is a lower bound even when the walk stops early. For an exact comparison with GNU du, check that the walk finished, saved coverage proves the scope and no unread place contains or lies inside the prefix. Require zero `AllocatedMissing` and `Unidentified`. Include the prefix’s own directory entry. A directory on another device contributes its own blocks only. GNU du’s `-sB1` normally descends there and `-sx` omits even the mount point’s own blocks. A same-device bind mount of an ancestor breaks the acyclic assumption: Swath can re-enter it.

<a id="draw-the-view-as-swath-du-does"></a>

## 3. Draw a bounded view

Build a `tree.Tree` with the total and nodes for prefixes and objects. Each node records bytes, objects, children and newest time. Make the children add up to their parent. If a hard-linked file has names in two sibling prefixes, assign its contribution to one for this display. Here `t` is that `*tree.Tree`. [Node and tally mapping](../../reader/README.md#the-du-view)

`tree.Select` chooses at most the requested number of rows. For each custom column, supply a heading, alignment and one cell per selected row, including any folded “more” row (an empty cell is allowed). In this separate rendering example, the extra column prices the bytes in each row at two cents per GiB.

<!-- example: render -->
```go
rows := tree.Select(t, 10)

// The program's figure per row: here 2 cents a GiB, for a fold too.
cost := tree.Column{Heading: "cost/mo", Align: tree.Right}
for _, r := range rows {
	cost.Cells = append(cost.Cells, fmt.Sprintf("$%.2f", float64(r.Bytes)/(1<<30)*0.02))
}
err := tree.Render(os.Stdout, tree.Layout{Label: "s3://bucket", Width: 80, Loc: time.UTC}, rows, cost)
if err != nil {
	log.Fatal(err)
}
```

As the width shrinks the renderer drops the bar, share, date and then the custom columns from last to first. Size, count and path stay, with a long path cut in the middle. You can choose the width and color. The renderer depends only on the standard library and the width tables from `golang.org/x/text`.

## Check it worked

The local example reports complete coverage and one file of four apparent bytes for each prefix. Adding the two rows would count the same file twice. The [rendering example](../../reader/du/tree/example_test.go) checks the whole terminal view, including the cost attributed to folded children.

## Next

[Read a saved inventory’s summary](../../reader/README.md#the-inventory-view) or [interpret the terminal view](../totals.md).
