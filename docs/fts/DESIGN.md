# Full-Text Search (FTS) in any-store — Design

Status: **draft / in progress** (branch `btree-fts`).

This document describes the lexical full-text-search layer being added to
any-store. It captures the architecture, the on-disk format, and — importantly —
the decisions that are **expensive to reverse** so we get them right on the
first pass.

## Goals & constraints

any-store is an embedded, single-process, pure-Go document store (the storage
engine is a custom B-tree, a Go port of SQLite's pager/wal/btree). FTS must fit
that substrate, not fight it.

- **Scale**: local-first / personal. 10k–1M documents, tens to low-hundreds of
  MB of text per device. Not billions of docs.
- **Latency**: interactive, sub-100ms for typical multi-term queries.
- **Updates**: real-time, incremental. Documents change constantly as the user
  edits. No batch rebuilds, no background segment merges.
- **Queries**: ranked bag-of-words (BM25) is the priority; prefix /
  search-as-you-type is important; phrase queries matter (and are load-bearing
  for CJK, see below). Fuzzy/typo tolerance is a later nice-to-have.
- **Multilingual**: Latin, Cyrillic, CJK, etc. Tokenization must "just work"
  without per-field language configuration.
- **Pure Go, no CGO, single binary.** The index lives inside the B-tree pages so
  it automatically inherits the WAL, atomic commit, at-rest encryption, and
  per-page checksums. No separate index file with its own durability story.

## Core decision: the B-tree *is* the inverted index

Classic FTS engines (Lucene/Tantivy, and SQLite's own FTS5) use LSM-style
immutable segments with background merges. That design exists to tame random
B-tree writes on multi-GB corpora — a problem we **do not have** at local-first
scale (the working set fits in the page cache). Building a segment/merge engine
inside our B-tree would pollute the single-writer transaction model for no
benefit.

Instead we lean into the B-tree: FTS is just a set of ordinary B-tree
namespaces, maintained synchronously inside the same write transaction as the
document it indexes. This mirrors exactly how any-store's existing range indexes
work (`ix:<coll>:<field>` namespaces, key-encode → `Put` in the write tx).

## Namespaces

Following the existing `ix:` / `vix:` conventions, FTS adds (per indexed
collection+index) these namespaces under an `fts:` prefix:

| Namespace      | Key                              | Value                                   | Role |
|----------------|----------------------------------|-----------------------------------------|------|
| `fts:docmap`   | `StringDocID` / `IntDocID`       | the other direction                     | map user UUID ⇄ internal int id |
| `fts:meta`     | small fixed keys                 | counters                                | `N` (doc count), total tokens (→ avgdl), IntDocID sequence |
| `fts:vocab`    | `term`                           | `varint(docFreq)`                       | BM25 `df`; CBO selectivity; prefix dictionary |
| `fts:docinfo`  | `IntDocID`                       | `varint(docLenInTokens)`                | BM25 doc-length normalization |
| `fts:postings` | `Tuple(term, IntDocID/128)`      | packed delta-varint blob                | the inverted index (bounded chunks) |

`fts:docterms` (`IntDocID` → analyzed terms) is optional — see "Updates".

### The internal integer doc id (`IntDocID`)

Documents have string/UUID primary keys. Posting compression relies entirely on
delta-encoding **monotonically increasing integers**, so postings never use the
string id. `fts:docmap` allocates a fresh sequential `IntDocID` per inserted
document from a counter in `fts:meta`.

> **Hard invariant:** `IntDocID` is strictly increasing and **never reused**,
> even after a document is deleted. The delta-encoding inside a chunk assumes
> ascending ids; reusing an id can place a smaller id after a larger one and
> corrupt the delta chain. Deleted ids simply leave holes (harmless — a varint
> gap of 5 costs the same as a gap of 1).

## Postings layout: bounded chunks

Two obvious layouts are both traps:

- **one key per `(term, docId)`** — no read-modify-write, but B-tree per-cell
  framing on every word occurrence bloats the file 5–10×.
- **one key per `term` with a monolithic posting blob** — appending one doc to a
  frequent term ("the") is a read-modify-write of a 100KB+ value that spills to
  overflow pages: catastrophic write amplification.

We use **bounded chunks**: group a term's postings into fixed blocks of
`CHUNK = 128` documents.

```
key   = anyenc.Tuple(term, IntDocID / 128)
value = [ version, <per-doc records...> ]
        per-doc record = DocIdDelta(varint), TF(varint), PosDelta1(varint), ...
```

- DocIds within a chunk are delta-encoded (ascending). Positions within a doc
  are delta-encoded (ascending, so deltas are tiny).
- A chunk holds at most 128 docs, so its value blob effectively never spills to
  an overflow page. A doc insert is a read-modify-write of a single <4KB B-tree
  leaf value, contained entirely in the page cache; commit writes only the few
  dirtied pages to the WAL. Write amplification is localized and bounded.

### Positions are always stored (v1)

Positions roughly double index size and decode cost, but are load-bearing: CJK
search is bigram-phrase search (below), so phrases are not optional. v1 always
stores positions. A future `DOCS_AND_FREQS_ONLY` per-field option (gated by the
version byte) can drop them for large bodies that don't need phrase search — to
be decided by measuring real index size on a representative corpus.

## Analysis pipeline (tokenizer)

Implemented in `internal/fts/analyzer.go`. Deliberately ~200 lines, three small
dependencies, no dictionaries:

```
NFKC normalize  ->  Unicode case-fold  ->  UAX#29 word split  ->  CJK bigram
```

- **NFKC** (`golang.org/x/text/unicode/norm`): collapses full-width forms,
  compatibility ligatures, and NFC/NFD spelling differences so text typed on
  different platforms/IMEs matches.
- **Case folding** (`golang.org/x/text/cases`): locale-independent
  search-oriented case folding (ß→ss, Turkish I, final sigma). NOT
  `strings.ToLower`.
- **UAX#29 word boundaries** (`github.com/rivo/uniseg`): splits spaced scripts.
  UAX#29 emits each CJK ideograph/kana/Hangul syllable as its own token.
- **CJK bigrams**: consecutive CJK characters are re-assembled into overlapping
  bigrams (`東京都` → `東京`, `京都`) at contiguous positions. A lone CJK char is a
  unigram. A CJK query is matched as a **phrase** over its bigrams (positional
  adjacency) and scored as one synthetic term: TF = the adjacency-confirmed
  occurrence count, IDF = the sum of the constituent bigrams' IDFs.

Explicitly **not** done: stemming (we can't assume a per-field language; prefix
search covers most of its value) and diacritic stripping (NFKC already makes the
*same* word match across NFC/NFD; accent-insensitive matching is a later toggle).

Dependencies added: `github.com/rivo/uniseg`, `golang.org/x/text`.

## BM25 scoring & stats

BM25 needs `N` (doc count), `avgdl` (avg doc length), per-term `df`, per-doc
length, and per-(term,doc) `tf`. Where they live:

- `N`, total tokens → `fts:meta`; `df` → `fts:vocab`; doc length → `fts:docinfo`;
  `tf` and positions → the `fts:postings` chunk record.

There is **no contention** (single writer). The only risk is WAL bloat from
rewriting the global counters many times. Mitigation: during a write tx,
accumulate stat deltas (`±1` to `df`, doc-length changes, `N`) in an in-memory
Go map; flush them to `fts:meta`/`fts:vocab` exactly once just before commit, so
those pages are dirtied once per tx.

`fts:vocab` does double duty: a point lookup gives the exact `df` of a term, so
the cost-based optimizer can estimate FTS selectivity precisely.

The query path accumulates per-document BM25 scores in `ftsScoreAcc` — a flat
open-addressing `IntDocID → score` table with O(1) generation reset, pooled
across queries and pointer-free (no GC scan). It replaces a per-query
`map[uint64]float64` that would grow/rehash as a common term accumulates
thousands of documents (the dense-`IntDocID` analog of `internal/vivf`'s
`u32fmap`). This cut heavy-query memory ~40% with no change to ranking.

## Write path (write-first): per-tx buffer + delta updates

Writes (single + batch insert/update) are the priority. The on-disk format is
unchanged — the wins are in how writes are *staged*. The bottleneck is B-tree IO
and WAL dirty-page amplification, not varint CPU (<1µs/chunk), so we stage in
memory and hit the tree once per touched key. (Implemented in
`fulltext_pending.go`; the `internal/simd` package is float32/int8 distance
kernels for the vector index and offers FTS nothing — see the design notes.)

**Per-tx write-back buffer** (`ftsPending`, mirrors SQLite FTS5's `fts5_hash.c`):
instead of read-modify-writing a postings chunk and the vocab `df` for every
term of every document, the maintenance path accumulates postings adds/removes
and `df` deltas in memory for the whole write tx, then flushes each TOUCHED
chunk/term to the B-tree exactly once, **in sorted key order** (cursor glides
left-to-right; same-leaf updates coalesce while pinned). A batch of N docs that
all contain "the" rewrites the "the" chunk once, not N times. The buffer is
writer-owned (single writer holds the btree write lock for the whole tx), reset
at tx start, and flushed at commit — the same lifecycle as the range-index
sketch.

**RAM bound:** once the buffer exceeds `ftsSpillPostings` (~200k buffered posting
ops) it is flushed mid-tx (safe — same tx, just written earlier), so a single
huge batch can't grow it without bound. Oversized buffer maps are released after
a bulk load rather than retained. The buffer lives across the writes of a
transaction, so the caps are what bounds a transaction's full-text memory. FTS5
bounds its hash by bytes (`nHashSize`, 1 MiB by default, checked in
`sqlite3Fts5IndexBeginWrite` as a document write begins). Here there are two
caps, checked after each document: `ftsSpillPostings` (200k posting ops) and
`ftsSpillBytes` (64 MiB of estimated heap). The op count alone is no bound — an
op is one (term, document) posting with as many positions as the term occurs,
so documents that repeat their terms hold any number of positions in few ops —
and the byte cap is FTS5's shape. The estimate (`ftsPending.bytes`) charges the
arenas, the journal and a fixed cost per op, chunk and vocab entry; it was
fitted to, and reproduces within 2%, the heap measured at 200k ops for two
shapes: 29 MiB for 4 KiB documents, 54 MiB for documents of a few words. The
byte cap sits just above the larger, so both shapes still spill at the op cap.
The peak is two caps (one parked generation, one live) plus the document being
written: 128 MiB by the estimate. Outside the bound are the savepoint marks
(below): one per buffered index for every savepoint open, O(savepoint depth),
dropped when oversized at the end of the transaction.

Both caps are far above FTS5's 1 MiB because of the cost of a flush. FTS5's
appends a segment; the flush here rewrites every touched chunk in place, so a
transaction is cheaper the fewer flushes it has: 2,500 documents of 4 KiB in
one transaction measured 540 µs per document at the 200k cap, 600 at 60k, 770
at 20k and 1,000 at 7k ops (about 1 MiB of buffer).

A `posSpan` addresses an arena with 32 bits. Before a document's postings are
buffered, `ftsIndex.reserve` checks that the arenas can take them, spills if
not, and refuses a document that fits no arena; the byte cap keeps the arenas
far below that, the check is what makes the spans safe.

**Savepoints: the buffer is journaled.** Every write on an open transaction
runs in a savepoint of its own (`db.enterWriteTx`), the analogue of SQLite's
statement journal. What the write puts straight into the B-tree — docmap,
docinfo, counters, the `IntDocID` sequence — goes with a rollback of that
savepoint, so the postings it buffered must go too, and the postings buffered
before it must stay; otherwise a later document that reuses the `IntDocID`
inherits postings of a document that was never stored. The buffer keeps an undo
journal for this (`fulltext_pending.go`):

- A savepoint takes a **mark** `{generation, position}` on every buffer the
  transaction has written to. The generation moves on with every flush; the
  position is the buffer's op count, 0 for an empty buffer.
- An op buffered under a mark that found the buffer non-empty logs a
  **pre-image**: for a posting, the state it replaces — none, a buffered
  removal, or a buffered posting (with its old value) — and whether the op
  created the chunk entry; for a `df` delta, the old value or its absence.
- A **rollback** plays the log back to the mark and cuts the arenas; undo
  removes the map keys it created (the buffer is empty when its maps are). A
  mark that found the buffer empty logs nothing and resets the buffer whole.
- A **release** drops the mark; the log stays for the enclosing savepoints and
  is dropped when none is left.
- A flush inside a savepoint that opened over a non-empty buffer (a spill, a
  `$text` read from a modifier, a schema change from a modifier) writes that
  buffer into the savepoint's scope, where a rollback un-writes it. Such a flush
  **parks** the generation it wrote instead of dropping it; the rollback puts
  it back and undoes it to the mark. A flush of generation `g` parks it iff an
  open savepoint has `mark.gen == g && mark.pos > 0`; a release drops `g` iff no
  remaining open savepoint has such a mark. Generations begun inside the
  savepoint are never parked — they go whole with its rollback — so one write
  that spills many times keeps one parked generation. A parked generation is
  under the caps: the caps are checked after a document, but a generation that
  a savepoint pins and that the next document could take past a cap is spilled
  before that document (`ftsIndex.reserve`, which takes the document at its
  most, every term's bytes counted, and a delete's removals as an insert's
  postings), so an oversized document is never parked with it. The live
  generation can pass a cap by the document being written. The peak is two
  caps and one document; FTS5, which parks nothing, has one cap and one
  document.
- A write nested in another (made by its modifier) can open over a buffer that
  already has a generation parked for the outer write; its mark would pin the
  live generation too, and a spill would park a second one. Before such a
  savepoint opens, the live generation of that buffer is flushed
  (`db.flushFtsBeforeStmt`): it was buffered inside the outer write, whose
  rollback un-writes the flush whole, so nothing has to keep it. This is
  FTS5's flush in `xSavepoint`, kept for the one case where the journal alone
  would not hold the bound. A buffer never has more than one parked
  generation.
- If the B-tree fails to roll a savepoint back, it may still hold what the
  scope wrote while the buffers are put back. The transaction has failed then
  (`txHandle.fail`), whether it has full-text state or not: every later
  operation and the commit return the error, whatever the transaction
  modified. A rollback that panics after it has claimed the savepoint is one
  that failed. Only an operation whose modifier's write failed this way can
  still flush a buffer, into a transaction that cannot commit. SQLite rolls
  the whole transaction back at once when it cannot close a statement journal
  (`vdbeaux.c` `sqlite3VdbeHalt`).
- A flush inside an open transaction that panics — the atomic one before a
  savepoint, a schema change or a read (`db.flushFtsPendingAtomic`) — is undone
  like one that returns an error, and the panic goes on. If the undo fails or
  panics too, or the panic is the undo's of a returned error, or the release's
  after a flush that succeeded, the full-text state is doomed
  (`db.ftsFlushErr`): every later flush and the commit fail, whatever the
  transaction modified. A spill that panics is a panic of the write it runs in,
  whose savepoint is rolled back. The commit's own flush (`commitFtsPending`)
  has no such guard: a panic there is a panic of the commit, before the B-tree
  commit.

The indexes a transaction buffered into are listed on their collection
(`collection.ftsTouched`), with the collection in `db.ftsDirty`. An index
stays listed until the end of the transaction, or until a rollback leaves it
with no buffer, no parked generation and no mark (an index whose build failed
is reachable from nowhere else). The savepoint hooks and the flushes visit
that list, not a schema version, so an index a later schema change drops still
has its marks and its parked generation when that change is rolled back.

One index has one buffer in a transaction, as FTS5 has one pending hash per
table per connection (`Fts5Index.pHash`): a write transaction pins a
collection's handle at its first use of it (`refreshLiveSketches`), so a
`Close()` waits for the transaction's end and an open by name returns the same
handle. Two buffers over the same trees would not compose once one of them can
be flushed alone, by a spill.

**Divergence from FTS5, and why.** FTS5 flushes the pending hash in
`xSavepoint` and discards it in `xRollbackTo` (`fts5_main.c`
`fts5SavepointMethod`, `fts5RollbackToMethod`). It can afford to: SQLite calls
`xSavepoint` at statement start only for a statement with a statement journal
(`vdbe.c` `OP_Transaction`, `p->usesStmtJournal`), which a single-row INSERT
does not have (`vdbeaux.c`: `usesStmtJournal = isMultiWrite && mayAbort`), so a
run of single-row writes in one transaction fills one hash and flushes once.
Here every write has a savepoint; flushing at each one re-decoded and rewrote
every chunk the documents share, once per document. Giving up the per-write
savepoint instead would need every write verb to check all its constraints
before its first B-tree write. The journal keeps the per-write atomicity and
reaches FTS5's outcome: one flush per transaction for single writes.

**Which savepoints still flush first.** A savepoint handed out (a nested
`db.WriteTx`) flushes before it opens, exactly as `xSavepoint` does, and so does
the scope of a schema change (`CreateCollection`, `createIndexes`, `DropIndex`,
`Rename`, `Drop`, `CompactVectorIndex`), which must find the buffers empty: it
may drop the trees a buffer would be flushed into. Both flush *before* their
savepoint, so the flush is outside its scope.

**A flush inside an open transaction is atomic.** The flush before a savepoint
and the flush for a read run in a B-tree savepoint of their own
(`db.flushFtsPendingAtomic`); the buffers are cleared only after every write of
the flush succeeded. A flush that fails is rolled back, the buffers still hold
everything, and a later flush writes them again. FTS5 instead keeps the error
(`Fts5Index.flushRc`, `fts5IndexFlush`) and fails every later flush until the
pending data is discarded; it needs no undo because its flush writes a new
segment and links it into the structure record last, so a failed flush leaves
only unreferenced pages. The flush here rewrites chunks and adds `df` deltas in
place: without the undo, a retry would add the deltas of the terms already
written a second time. Only when the undo itself fails is the error kept the
FTS5 way (`db.ftsFlushErr`). A spill needs no savepoint of its own: it runs
inside the write that filled the buffer, and that write's savepoint (or its
transaction) undoes it.

The cost of the savepoint: the pager keeps a copy of every existing page the
flush rewrites until the savepoint is released (`pager.getWritablePage`). A
near-cap buffer of 4 KiB documents (199k ops) flushed this way copied 618
pages (2.4 MiB) into an empty index and 5,316 pages (20.8 MiB) into one that
already held 5,000 such documents — about one page per touched chunk and vocab
leaf, on top of the buffer. With no savepoint open around the flush the copies
go when the flush is done. Inside one — a nested `WriteTx`, or the write whose
modifier caused the flush — the release of the flush's savepoint hands them to
the enclosing savepoint (`pager.releaseSavepoint`), and they stay until that
one ends.

**Reads inside a write transaction flush.** FTS5 queries read the pending hash
as one more segment (`fts5_index.c` `fts5MultiIterNew`, `fts5SegIterHashInit`),
so they need no flush. The readers here — the search, the prefix walks, the
prober, the plan statistics, `Collection.Stats` — read the B-tree alone, and
merging the buffer into each of them (and into every `df` they use) is a larger
change than this buffer; instead each of them flushes as it starts reading
(`db.flushFtsPendingFor`): when the plan is compiled (for the statistics), when
the iterator first moves (the search, the probe), and in `Stats`. For the
full-text state the visible result matches FTS5's: a statement prepared before
a write and stepped after it reads the postings, `df` and `N` of the write.
What the flush does not cover is the rest of the plan, compiled at `Iter`: the
bounds of a secondary-index scan a probe plan runs on are those of `Iter`'s
time, and a streaming probe that goes on after its first step reads later
postings with the statistics of the first step. Both hold for any iterator
made in a write transaction and are documented as limits
(`docs/full-text-search.md`, §5). An iterator whose first step panics — its
flush, say — and is recovered fails its later steps with an error; SQLite
aborts a statement whose `xFilter` fails (`vdbe.c` `OP_VFilter`). That holds
for the full-text iterator itself: a parent that drains it at its own first
step, such as an in-memory sort, can still end with a partial result after a
recovered panic, as it does over any child that panics — the iterator layer's
behavior, not the full-text index's.

**Strong cross-process consistency:** the buffer is purely a per-transaction,
in-memory staging area, flushed into the **same atomic btree commit** as the
documents. There is no cross-transaction or cross-process in-memory cache, so
another process opening a read tx after commit observes a complete, consistent
index, and a crash never leaves a document without its postings. `IntDocID` is
allocated by reading `fts:meta seq` fresh from committed state each tx (under the
cross-process WAL write lock), so two processes never collide. (Verified by
`TestFtsMultiprocessConsistency`, which drives a real child process.)

**Stable `IntDocID` delta updates.** An update keeps the document's `IntDocID`
and diffs old vs new token streams: removed terms drop the id from their chunk,
added terms insert it, unchanged terms do nothing. The `IntDocID` is reused, so
chunks never accrete tombstones (no vacuum is ever needed) and `maxIntDocID` grows
with documents indexed, not with edits. (A document that loses all its text leaves
the index, and gets a new id if it gains text again.) The diff is also the
write-throughput win: delete+insert would rewrite the chunks of every term.

A term is unchanged when its positions are the same and lie in the same fields;
the document's length is in docinfo, not in the postings. Positions run through
all indexed fields, in their order in the index, so a change at the end of the
last field with text touches a couple of chunks, not all of them, while one that
adds or removes tokens earlier also rewrites the terms behind it. One shape is
always rewritten whole: a document whose first tokens follow a token-less element
of the same array, which builds up to v2.3.0 laid out differently.

The old stream comes from analyzing the old document again, so the diff relies on
the analyzer giving the tokens it gave when the document was indexed, and on no
write being lost. When the length in docinfo is not the old stream's, the index
holds something else (another Unicode version split the text otherwise, or a
release up to v2.5.0 lost the write of the length), and the next update of the
text rewrites the document whole. That repairs its postings and its length, and
the token total stays the sum of the stored lengths, if it was that before. It
does not repair:

- the document frequencies. Removing a word the index had lost still counts it
  down, and a term the vocabulary does not have is not looked up, so no document
  is found by it;
- postings of terms that neither the old nor the new stream has;
- a difference that leaves the length the same, which goes unnoticed: a release up
  to v2.5.0 lost postings and not the length, or another Unicode version changed
  words and not their number.

Recreating the index repairs all of it. An update that leaves the indexed text as
it was only looks up the document's id (except for that one shape, which any
update rewrites).

## Public API (locked)

**Declaration** mirrors the vector-index format: a `Kind` discriminator on the
existing `IndexInfo` plus a kind-specific params struct, declared through the
existing `CreateIndex`/`EnsureIndex`. (On the vector branch this is
`Kind IndexKindVector` + `Vector *VectorParams`; FTS adds the parallel
`Kind IndexKindFulltext` + `Fulltext *FulltextParams`.)

```go
type IndexInfo struct {
    Name     string
    Fields   []string
    Unique   bool
    Sparse   bool
    Kind     IndexKind       // IndexKindRange (default) | IndexKindFulltext
    Fulltext *FulltextParams // when Kind == IndexKindFulltext
}

coll.EnsureIndex(ctx, IndexInfo{
    Kind:   IndexKindFulltext,
    Fields: []string{"title", "body"},
})
```

**Query** uses MongoDB-compatible syntax: the `$text` operator matches, and the
relevance score is read/sorted via the `$meta: "textScore"` convention.

```go
coll.Find(`{"$text": {"$search": "east tokyo"}}`).
    Sort(`{"score": {"$meta": "textScore"}}`)
```

## Query / planner integration (first-class, mirrors the vector index)

FTS is a **first-class planner source**, integrated exactly like the vector
index. A `$text` predicate drives the query unless a selective restriction
makes the probe form cheaper (the FtsProbeIter plan of `text_plan.go`);
`BuildPlan` otherwise builds:

```
FtsIter -> [FilterIter(residual)] -> [SortIter(real field)] -> [LimitIter]
```

- **`FtsIter`** (`internal/qplanner/fts_iter.go`) is the source. Its
  `FtsQuerySpec{Search FtsSearchFunc, Ordered}` carries a search **closure**
  (the anystore layer injects BM25 over the namespaces, so qplanner stays free of
  any fts/analyzer dependency — the same `VectorSearchFunc` trick). On first
  `Next()` it runs the search (all candidates, score-ranked), then streams them
  lazily, fetching+parsing each doc, injecting the `_score` virtual field, and
  recording `Plan.Scores`.
- **Residual filter**: everything except the `$text` clause runs as a downstream
  `FilterIter` over the ranked candidates (the `_distance`/residual analog).
- **Sort**: no sort (or `{$meta:"textScore"}`) ⇒ the `FtsIter` is `Ordered`
  (score-descending), so the planner emits no `SortIter` and streams straight to
  `LimitIter`. A sort on a **real field** inserts a `SortIter` that re-orders the
  candidates.
- **Score sidecar**: `Plan.Scores` (docId→BM25) + the `_score` virtual field are
  the `Plan.Distances`/`_distance` analog. The public iterator exposes
  `Score() float64` (mirrors `Distance()`); `{$meta:"textScore"}` maps to
  relevance order.
- `Iter`, `Count`, `Update`, `Delete`, and `Explain` all flow through this one
  plan (via `PlanParams.Fts`), so `$text` works uniformly across every operation
  — Explain shows the `FtsSearch` plan.

To guarantee a correct global top-k the search exhausts the query terms' chunks
(cheap at our scale: decoding ~100k varint postings is single-digit ms). No
index-intersection pushdown is built into the postings format.

Phrase / CJK matching (**implemented**, Phase 1 — see `any-store-tests:docs/any-store/fts/FTS-V2-PLAN.md`) is a
zig-zag merge join on `IntDocID` across the phrase terms' chunks (`termStream`),
then a positional adjacency check; it scores the phrase as a synthetic term
(TF = adjacency count, IDF = Σ of constituent IDFs). A CJK run analyzes to
adjacent bigrams and is matched as an implicit phrase.

Prefix / search-as-you-type (**implemented**): prefix-scan `fts:vocab` for
every completion (no cap — coverage is complete) and score the clause as ONE
term over the merged postings: per document the completions' per-field TFs add
up (`fulltext_prefix.go`, a pooled dense doc table), the IDF comes from the
number of documents holding any completion (FTS5 scores a prefix token the same
way; the IDF is corpus-wide like every other clause's, a `$fields` scope
affects matching and tf only). `"phrase"*` runs the phrase merge for the fixed
terms, records each occurrence's end, then walks the completions' postings once
and counts the completions that follow an end. `^` (FTS5's initial-token
operator) anchors a clause at position 0 — the first token of the first field
that yields tokens, so in an array field the first element with tokens anchors;
positions are a single global sequence per document and the per-field starts
are not stored, so FTS5's per-column anchoring would need per-document field
offsets in docinfo (reserved for docinfo v2 with per-field lengths). `$fields`
scopes a query by the postings' field mask; a position's field follows from the
per-field TFs (the first TF_f positions belong to the lowest occupied field,
and so on), so phrases are scoped exactly with no format change. A prefix
clause has no probe form (its merged IDF needs the full walk): `detectFtsQuery`
hands the planner no Probe for it, so the driver is the only plan and the plan
stats are computed for Explain only. The completions are streamed from the
vocabulary straight into one reused postings cursor (SeekNear: postings keys
are length-major, so a next completion of the same length is often on the leaf
already held); nothing is materialized per completion. The corpus-wide document count of a scoped prefix
or a phrase-prefix is a bit set over IntDocID laid out per touched block (an
unscoped prefix counts its TF table); only in-scope documents take a slot in
the TF table. A
document whose first tokens follow a token-less array element is rewritten
whole on update (`leadingTokenless`), since earlier builds laid its positions
out differently.

Boolean require/exclude (**implemented**, Phase 1) come from the typed
`$require`/`$exclude` sub-fields of `$text` (not inline `+`/`-`): required clauses
gate a per-doc `requiredMask` in the accumulator; excluded clauses tombstone
matching docs. `$defaultOperator:"and"` makes bare `$search` terms required.

## On-disk invariants that are expensive to change

Lock these three; everything else can evolve in later versions:

1. **Version byte** — the first byte of every `fts:postings` value is a format
   version. Without it we can't migrate blobs in place (e.g. to add a per-chunk
   max-TF for WAND skipping, or repack varints). Mandatory.
2. **Chunk divisor = 128** (power of two). Changing it rekeys the entire
   `fts:postings` namespace, forcing a full re-index. Pick 128 and never change.
3. **Stable, per-document `IntDocID`.** An `IntDocID` is allocated once when a
   document is first indexed (`seq` is monotonic for *new* documents) and stays
   bound to that document across its edits, as long as it has indexed text — the
   delta-update reuses it. It
   is never reused for a *different* document. A chunk's postings are
   delta-encoded ascending by `IntDocID`; keeping the id stable preserves a
   document's position in its chunk across edits and prevents tombstone
   accretion (so no vacuum is ever needed).

Changing any of these requires a blocking, multi-minute re-index on upgrade.

## v1 cut line

Build exactly this, in order:

1. **Analyzer** — NFKC + fold + UAX#29 + CJK bigram. ✅ (`internal/fts/analyzer.go`)
2. **Postings codec** — pure-Go `pack`/`unpack` of the
   `[version, DocIdDelta, TF, PosDelta...]` chunk blob, with benchmarks proving
   microsecond decode.
3. **Namespaces + write path** — `docmap`/`meta`/`vocab`/`docinfo`/`postings`;
   IntDocID allocation; insert/update/delete maintenance. ✅
4. **Read path** — chunk fetch, BM25 over the `ftsScoreAcc` accumulator, top-k.
   ✅ (`fulltext_search.go`)
5. **Planner hook** — `$text` in the AST; `FtsScan` drives, residual filters
   evaluated post-yield; `{$meta:"textScore"}` relevance sort. ✅
6. **Write-first staging** — per-tx write-back buffer (sorted flush, RAM-spill
   cap), stable-`IntDocID` delta-update, reusable term maps. ✅
   (`fulltext_pending.go`). Measured: batch insert ~1.5–2×, interactive edit
   ~1.9×, heavy query memory −40%.

**SIMD:** rejected for FTS — the `internal/simd` kernels are float32/int8 vector
distances; the FTS write path is B-tree-bound (≈80% of allocs are btree page
ops) and the read loop is gather/scatter-shaped, neither of which SIMD helps.
The lever was data layout (write-back buffer, dense `ftsScoreAcc`), not
vectorization.

**Compression (anyenc S2):** rejected for the index data. The doc btree already
S2-compresses whole documents, but FTS data is the wrong shape for an LZ-family
byte compressor:
- Postings are delta-varints — dense small integers with no recurring 4-byte
  patterns — in <512-byte chunks (below S2's dictionary warm-up). S2 yields
  ~1.0× while adding compress-on-write / decompress-on-read CPU to the hot RMW
  path. The right tool is *integer* coding, which we already do.
- Vocab front-coding is the correct dictionary tool but lives in the B-tree node
  format (off-limits); doing it at the app layer (term-blocking) would break the
  B-tree's native binary search for prefix/range — not worth ~1MB.
The real footprint lever is structural, not compression: a positionless
(`DOCS_AND_FREQS_ONLY`) mode halves the postings (positions are ~50% of them).
At ~19MB index for 29MB text (with positions), the index is already well-coded.

Implemented since the original v1 cut (Phase 1, `any-store-tests:docs/any-store/fts/FTS-V2-PLAN.md`): phrase /
positional CJK matching; prefix search (merged-term scoring, uncapped), phrase-
prefix, anchored `^` clauses, `$fields` scope; boolean require/exclude
(`$require` / `$exclude`) and `$defaultOperator`.

Explicitly **deferred to v2+**: per-field length normalisation (docinfo v2;
BM25F weights and `b`/`k1` are in); replacing
the per-doc `docinfo` `Get` with an in-memory dense quantized doc-length array
(safe now that `IntDocID` is stable and dense); fuzzy/Levenshtein search over
`fts:vocab`; chunk-level (max-TF) WAND skipping; configurable analyzers /
stemming; `DOCS_AND_FREQS_ONLY` positionless fields. Stop words are intentionally
indexed (cheap under delta-varints; personal-notes users search "to do" etc.).
