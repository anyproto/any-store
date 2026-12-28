### Query Planner (`qplanner`)

The query planner builds an **iterator chain** that executes queries efficiently using a **Cost-Based Optimizer (CBO)** driven by frequency sketches for cardinality estimation.

---

### Architecture Overview

```
Query → BuildPlan (CBO) → Iterator Chain → Results
```

1. **Cost Estimation**: For each candidate index, estimate the number of matching documents using `IndexSketch` (xxhash-based frequency sketch) and compute the total query cost.
2. **Plan Selection**: Generate three candidate plans (FullScan, IndexSeek, IndexScan) and pick the one with the lowest cost.
3. **Execution**: The root iterator is called repeatedly via `Next()` to produce `(key, docId)` pairs.

`$text` and `$knn` queries go through their own cost-based selection
(`text_plan.go`, `knn_plan.go`) — see **Full-text and vector plans** below.

---

### Cost Model

Constants defined in `cost.go`:

| Constant | Value | Description |
|---|---|---|
| `CostIndexSeek` | 0.5 | Cost of a B-tree traversal to find a key (per bound/seek) |
| `CostDocFetch` | 3.0 | Cost of a random point lookup in the data B-tree (index → data) |
| `CostScanDoc` | 1.25 | Cost of reading one document on a full scan: sequential page walk plus decompress and decode to the point of rejection |
| `CostSeqRead` | 0.1 | Cost of a sequential cursor read per index entry |
| `CostFilter` | 0.5 | Cost of in-memory predicate evaluation |
| `CostSortSwap` | 0.25 | Cost of an in-memory sort swap (includes re-fetch overhead) |
| `DefaultRangeSelectivity` | 0.25 | Fraction for a range the planner cannot measure (SQLite's one-bound factor) |

`CostScanDoc + CostFilter` is half of `CostDocFetch + CostFilter`, so above 500
documents a filter matching under 50% of the collection is served from an
index. Measured on the index path against the scan, a random fetch costs about
3× a scanned document at ~700 B, 1.8× at 1 KB with twenty fields and about 1× at
4 KB; the model errs toward the index because a full scan chosen for a range
that turns out selective costs 10–20× while an index chosen for a broad one
costs 1.3–1.6× on small documents and nothing on 1 KB ones.

#### Selectivity Estimation

- **Equality** (`a = 1`): `P = sketch.Estimate(encodedValue) / TotalDocs`
- **Several points** (`a $in [...]`): the sum of the points' counts, no more
  than the index's entries (`IndexSketch.pointEntries`). A count is that of a
  hash bucket, about 1/1024 of the entries even for a value the index does not
  hold, so that shared part (`background`) is counted once instead of for each
  point: it is the mean of 128 buckets, or of as many as there are points, without
  the two fullest, which hold the heavy values. What is left is not rated below
  the noise of the background, its standard deviation times the root of the number
  of points.
- **Range** (`a > 5`): `f = Cursor.RangeFraction(bounds)` — the fraction of the
  index's entries inside the bounds, interpolated from the live index B-tree
  (one descent per endpoint; a range the index holds nothing of measures as
  `1e-6`, not as unmeasured). An endpoint is ranked before or after all the
  entries of its value, as its operator leaves them out or takes them in:
  `e <= 0` over a field that is zero in 99% of the documents is 99% of the
  index, and `e > 0` the rest. (One longer than 64 KiB ranks before its own
  entries: they do not count where the range ends with it, and do where it
  starts behind it.) The seek is priced at `f × EntryCount` entries:
  a multikey index holds one entry per array element plus the whole-array
  entry, a single-field chain fetches once per in-range entry and a compound
  chain dedups by document before the fetch, so entries bound it from above.
  The documents matched are `min(f × EntryCount, TotalDocs)`. An index whose
  entries outnumber the documents is rated on its wide seek bounds, never on
  a conjunction's intersection: a document can satisfy each conjunct through
  a different element. For the same reason an index not proven free of arrays
  rates its first field alone by the intersection, and a sparse one, whose
  entries do not tell, rates a list by all of it.
  `DefaultRangeSelectivity` applies only when nothing
  was measured. The `$text` and `$knn` planners measure ranges the same way.
- **Primary key**: one document for each id of a list, for a range
  (`id > cursor`) the fraction of the data B-tree it covers, measured the same
  way; the full scan reads only that part. The rest of the filter is rated
  without the key's conditions, `P_inside`: the rate the full scan meets among
  the documents it reads. An index plan, which does not seek by those bounds,
  meets the filter at `P_total = P_inside × idDocs / TotalDocs`. Without
  primary-key bounds the two are equal. The `$knn` planner does not tell them
  apart: it rates every condition by the indexes, and prices `KnnProbeIds` by the
  number of ids.
- **Combined** (AND): `P_total = P(a) * P(b)` (independence assumption), with
  the default for a field no index leads with. A field is rated by all the
  indexes that lead with it (`leadingRate`), and the lowest rate counts: a
  bucket with a heavy value in it rates its other values too high. An index that
  can count too few is asked only where no other rates the field: a sparse one,
  one whose statistics have not seen the documents, and for a range one with
  arrays behind the field. A condition that a missing field meets (`null`) is
  not rated by a sparse index at all: it holds none of those documents. So the
  rate does not depend on the order of the indexes, which a reopen changes.
  Where two fields are rated by sparse indexes and one of these holds both, the
  share of the documents that carry them counts once. A sparse index whose
  fields the filter asks for, one of them by presence alone
  (`{a: {$exists: true}, b: 1}`), adds its share where nothing has rated them.
  Where the bounds of an index on several fields are the whole filter
  (`boundsRateFilter`), their joint rate is `P_total` instead, for every plan
  but those of `$knn` (`jointRate`). A joint count far above `P(a) * P(b)` is
  that of conditions that go together, or of a heavy value in the same bucket.
  For one point the tree tells which (`measuredPoint`, two descents, where the
  count is more than twice the product), and its answer is the count of the seek
  as well. For several, `P(a) * P(b)` stands in for a count above twice the rate
  of a condition alone, and makes up the share
  `(max(background, its noise) / count)²` of the rate below that: the closer the
  count is to the background of its buckets, the less it says. No rate of the
  whole filter is above that of a condition measured alone, the primary key's
  share, or the share of the documents a sparse index holds, where the filter
  asks for all its fields. Left out of the joint rate are an index nothing has
  measured, one that holds arrays from its last bound field on (an entry says
  nothing of an array's other elements, and the scan reads several of them for
  one row), and, under several values for a field, one that may hold arrays at
  all: a document has an entry for each of them.
- **Within an index's bounds**, `P_within`: the share of the entries in them
  that pass the filter: `P_total / idxSel`, at most one
  (`filterRates.withinBounds`).

#### Plan Cost Formulas

**Plan A: Full Collection Scan**
```
Cost = CostDocFetch + (EffectiveDocs - 1) × CostScanDoc + (EffectiveDocs × CostFilter)
     [+ sortCost(EstimatedYield) + EstimatedYield × CostMaterialize   when the scan must sort]
```
`EffectiveDocs` is the collection, the fraction a primary-key range covers, or
the point lookups of fixed primary-key bounds (`len(idBounds)`). The first
document of a walk costs a lookup, the descent to it. Fixed-key lookups, and
every read of a collection of 500 documents or fewer (shallow tree, no
sequential advantage), are priced at `CostDocFetch`. So is a walk that a LIMIT
is expected to end within 500 documents: that takes the matches for spread
evenly over the keys, and in a queue they all lie behind the finished ones. The
range of a walk that no LIMIT is expected to end is measured, and its documents
are priced as steps however few they are.

**primary-key-sort optimization**: Sorting by the primary key (asc or desc) is free — FullScan naturally reads in primary-key order. When the sort is primary-key-only, `fullScanNeedSort` is false and no SortIter is created. The `Reverse` flag on FullScanIter handles descending order. This works with or without a filter. (The primary key is the collection's configured key field, default `id`.)

**Limit-aware FullScan**: When the plan is FullScan with primary-key-sort (no sort needed) and a LIMIT is present:
```
EffectiveDocs = min(EffectiveDocs, (LIMIT + OFFSET) / P_inside)
```
This accounts for early termination — e.g. `Find({"a":5}).Sort("id").Limit(10)` with 1% selectivity only needs to scan ~1000 docs, not the full collection.

**Plan B: Index Seek (Filtering Priority)**
```
E = pointEntries(points)  // points: estimated matching entries; range: f × EntryCount fetched entries
Cost = nSeeks × CostIndexSeek + (E × CostDocFetch) + (E × CostFilter) + sortCost(FilteredYield)
```
Sort cost is zero if the index covers the sort order.

**Limit-aware IndexSeek**: When the index covers the sort order (`ExactSort`) and a LIMIT is present:
```
scanSel = P_within           // fraction of index-matched docs that pass remaining filters
S = min(E, (LIMIT + OFFSET) / scanSel)
Cost = nSeeks × CostIndexSeek + (S × CostDocFetch) + (S × CostFilter)
```
This avoids charging for fetching all E docs when only a few are needed.

**Plan C: Index Scan (Sorting Priority)**
```
scanSel = P_within                    // fraction of the index range that passes the residual
Population = max(TotalDocs × idxSel, entries in the range)
With LIMIT: S = min((LIMIT + OFFSET) / scanSel × entriesPerDoc, Population)
Without LIMIT: S = Population
Cost = (S × CostIndexSeek) + (S × CostDocFetch) + (S × CostFilter)
```
No sort cost since the index provides order. With covering filter fields the
seek term becomes `S × CostSeqRead` and only `S × coverSel` rows are fetched. A
list of more values than the range has entries costs a seek for each of the
others too, `CostIndexSeek`, those of the part the walk covers.

**Group-wise sort (an index that orders a sort prefix, under a LIMIT)**:
`Sort(m, name).Limit(n)` over an index on `m` is a partial match: the scan
yields the rows in runs of equal `m` (groups), the `SortIter` above it sorts
one group at a time by the rest of the key, and the scan ends with the group
that fills the limit. Such an index is a Plan C candidate, and a bounded
Plan B seek on it keeps its order too.

The plan sorts in groups only inside a gate (`gateGroupSort`). Outside it
the candidate is priced and run as it is without the feature, its rows
sorted whole:

- the query returns rows under a `Limit`: not a count, not an offset alone;
- the plan is read outside a write transaction, or is a bulk write's own
  (the query layer's part of the gate): a write through the reading
  transaction can end the index's proof between two rows of an open
  iterator, and a bulk write collects its ids before its first write;
- the sort is made of standard fields (`StandardSort`), and each field of
  the matched run reads the document along the index field's own path;
- the filter holds no filter of the caller's own and no `$text` or `$knn`
  clause, and the query has no primary-key bounds;
- the index is proven to hold one entry per document
  (`PlanParams.ScalarProof`: the plan reads the proof last, and only for a
  candidate that may win), it is not sparse over a path through objects, a
  sparse index holds every document the filter can match, and the
  candidate is neither a lookup of points nor the `[ordered]` second
  candidate of its index. A cover lookup yields several points in bound
  order, and the others keep the plan that sorts them whole. One point that
  pins every grouping field
  leaves one group, and bounds that reach a field behind the grouping ones
  lie inside one group each: their sort is the whole sort;
- the candidate's bounds are one range or two (the pieces of a `$ne`, a range
  under each of two `$in` values): a scan of more pays a seek for each, which
  the plan does not charge;
- the candidate's bounds carry the whole filter (`boundsCarryFilter`): every
  key of the filter reads the document along the path of an index field of
  the bound prefix, segment by segment (the literal key `"a.b"` is not the
  path `a.b`), under a predicate whose bounds are its exact image: a
  comparison, an `$in`, a `$type` or a `$regex` that yields bounds, the
  filter that matches everything (`query.All`, which a filter built in Go
  can hold under a key), or a conjunction of such (`boundedValue`). A key
  inside a key reads on from the value the outer one found, another path
  than the one its bounds are taken for, and a predicate that yields no
  bounds (an `$in` of no value, `$lt: null`) is a residual. Every entry the
  scan reads is then a row, and the limit ends the scan where the plan
  locates it. A residual
  filter would end it where the plan rates that residual to pass, and a
  field no index rates is rated by a default;
- or the candidate has no bounds, its index is sparse, and the filter asks
  for nothing but the presence of the index's fields
  (`presenceCoversFilter`), one behind the grouping fields included: the
  index holds the filter's rows and no other. `{g: {$exists: true},
  b: {$exists: true}}` under `Sort(g, s)` is a group-wise seek of a sparse
  index on `(g, b)`.

Every candidate is first priced as it is without the feature: its rows
sorted whole, with the chain and the proof it has there. A candidate inside
the gate is then priced a second time, as a group-wise sort, against the
best cost of that first round: the same index sorted whole is among them
where its bounds make it a seek. `Explain` lists it as `IndexSeek(m)[group]`
or `IndexScan(m)[group]`.

A group-wise plan pays `CostGroupPlan` (16): what locating its scan costs
the plan and sorting in groups costs the run, measured at about four
fetched rows. Nearly all of it is the locating (`CostGroupLocate`, 15),
which the plan pays whether or not the candidate is chosen. So the
candidate is priced only where the most it could save repays both: where
the entries the limit needs (or its whole range, when that is less), with
`CostGroupPlan` and `CostGroupLocate`, cost less than the best plan so far,
of the first round or a group-wise one priced before it. Otherwise neither
its proof, its sketch nor its index is read, and it is not listed. Its
proof is read then, with one more check (`groupProven`): predicates on one
field that exclude one another leave the bounds one predicate's and the
others a residual, and such a candidate is none. The candidates are priced
lowest name first, so the order is the same whatever order the indexes come
in. What a candidate is weighed by before it is located is the least it
could cost, the entries the limit needs. So of several indexes whose scans
read the same entries the others are left out behind the first only where
that scan reads no more than a few entries beyond the limit's; where its
groups are longer, each is located. A candidate that could beat the best
plan by less than `CostGroupLocate` is left out, a hint's boost counted in
what it could save. An index that orders more of the sort is no exception:
with indexes on `a` and on `(a, b)` and two documents to a value of `a`
that differ in `b`, `Sort(a, b, z).Limit(1)` is planned on the first,
priced first by its name, at two fetches; the second would read one, and
the 4.5 it would save does not repay its locating. Indexes that are each located cost the plan a
locating each, whichever is chosen. One that is priced is a candidate only when its scan ends
before its range does (`early` in `groupScan`): a range the probe reads to
its end as one group, and a range the limit does not fill, are read whole
and sorted whole. So is a range whose located entry is longer than a leaf
(4096 bytes) and keeps part of its grouping fields off it: of such a key
the probe reads what its leaf holds and no overflow page, and nothing then
shows where that entry's group ends. The probe is located at the entry of
the limit's last row, or at the first key longer than a leaf that it reads
on the way, the scan's first entry among them: such a key ends its budget.
Shorter keys end it too, where the limit's last row lies further than its
budget of 64 leaves reaches, which the keys it reads draw on as well (with
a key to a leaf, within about 64 entries), and so does a need of more than 1024
entries (`entryWalk`), whatever is left of the budget: the probe is located
where it ended, and the rest of the need is priced from the sketch.
A key that spills keeps as little as 489 bytes of it on a 4 KB leaf, so
this depends on the length of the whole key, not of the grouping value
alone. A shorter key that spills (over 4060 bytes in a format 6 file, over
1001 in a format 5 one) the probe reads whole. Those lengths are a page's
with no reserved bytes, an unencrypted in-memory database's: where the
pages carry a checksum, a file's default, a key spills over 4044 and over
996 bytes and keeps 487 at least, and encrypted pages, in a file or in
memory, hold less again. A group
too long to count (1024 entries) is sized by the sketch, and its range is taken to go on behind it
where it is rated to hold more. A query that a plan of the first round
serves at least as cheaply has the plan it has without the feature; its
report lists the `[group]` candidates that were priced, beside the others.

A scan reads every key whole, the document's id being its last field, and
a key that spills from its leaf is gathered from its overflow pages into a
copy. The group-wise candidate pays for that (`groupKeyCost`): each key of
its scan that spills is charged `CostKeyPage` (15) for every 4092 bytes of
its length, a calibrated price and not a count of the overflow pages it is
read from, and keys their leaves hold whole are charged nothing, whatever
their length. The keys are measured
on the tree (`scanSpill`), for a candidate that is the best plan without
them: one that loses anyway is not measured, nor one that costs as much as
the best plan and loses the tie by its name. Nor is one weighed against its
own index sorted whole: that plan reads every key the group-wise scan
reads, and more, and is not charged for them. Such a candidate becomes the
best plan at its cost without its keys, and a candidate of another index
priced after it is weighed against that cost: where a range makes a seek of
the lowest-named index the plan to beat, that index is scanned group-wise
with its long keys, though another holds short ones. The measure
replays the scan over what the leaves hold of the keys (`KeyLocal`). It
enters each bound as the probe does: the entries it reads there are read as
the probe reads them, a spilt key of no more than a leaf whole, and where the
bound has an edge it gets there by a seek, whose comparisons are the
btree's and read the long keys they compare whole:

- it reads every key of a scan rated at up to 1024 entries (`keyWalk`), and
  of one rated longer every second key, or third, and so on (a step of the
  rated entries over 1024, rounded up): up to 1024 keys, more than 512 where the
  scan's ranges hold the entries it is rated to read and the measure reads
  them all, each rated for a step of entries, the last one too. The steps are counted within each range of
  the scan, from the range's first entry. A long key among short ones is
  then counted for its neighbours as well, or missed between two keys read,
  and the scan is charged for up to a step less one entries more than it
  reads, in each of its ranges;
- it walks 4096 leaves beyond those its ranges are entered on
  (`keyLeaves`), and rates the entries behind them by those it read: keys
  that spill only behind them are not seen;
- a spilt key is told from a bound's edge by the part its leaf holds (489
  bytes at least on a page with no reserved bytes, 487 with a checksum,
  fewer on an encrypted page), as the probe tells a key longer than a leaf.
  One of a leaf or less the probe reads whole; the measure reads whole only
  the keys it meets while it enters a bound. Where the edge is longer than
  that part and begins with it, the key
  is counted with the scan's own, whichever side of the edge it lies on.
  The key behind a bound's end, which the scan reads whole to find that the
  bound has ended, is not among the entries the plan counts for the scan.
  So at a long edge the measure can count keys on either side of it that
  the scan does not read, and miss keys the scan reads (under `g != v`
  with `v` longer than a leaf, the keys that hold `v` and those that go on
  behind it): the price is an estimate, above or below what the scan
  reads;
- it stops once the candidate, with the keys read so far, costs more than
  the best plan: the sum the plan itself compares, so a candidate whose
  measure stopped has lost, and one that ties is measured on. The cost
  `Explain` lists for a candidate that lost by its keys is an estimate,
  above or below what its scan would cost: the measure reads as many
  entries as the plan rates the scan to read, which the scan may end short
  of or run past, it samples a long scan, and it miscounts at such an
  edge. A candidate can lose by it
  where the keys counted one by one would let it win.

`CostKeyPage` is measured: with a group of documents that hold such keys
ahead of small ones (1024 documents, keys of 4.1 to 24 KB), a full scan
becomes the faster plan at a group size that puts 4092 bytes of key at 7.8
to 12.2, the most for the keys just longer than their leaf holds (4.1 KB)
and under 10 from 6 KB on. 15 leaves a margin above that for a file, where
the two plans' times came out up to a quarter apart from one run to the
next, and for another machine: with those shortest keys the plan turns to the full scan at a
group a seventh shorter than the one at which the two plans meet in memory
(105 keys against 123). It prices the longer keys at up to 1.9 times what
they cost: with them the plan stays a full scan for a group up to 1.8 times
shorter than that one, where the group-wise plan would take three quarters
of the time. Measured on format 6 files with the default page cache, the
long values one repeated byte, which the documents compress and the keys do
not. The first
round's candidates are priced as they are without the feature, the length of what they read
unseen: neither the keys of an index scan nor the documents of a full scan.
So where every document holds the long field, a group-wise plan pays for
its long keys against a full scan that pays nothing for its long documents,
and loses where it would be the faster by far (1024 documents of 6 to 24
KB: about 2.5 to 15 times). The plan is then the one the query has without
the feature.

What the plan does not price can make the group-wise plan the slower one:

- the length of the keys their leaves hold whole. A group-wise plan is
  priced below a full scan wherever its rated group and scan come out
  cheaper: up to a first group of roughly half the collection in the usual
  case, and it can be most of a collection of 500 documents or fewer,
  whose full scan is priced at a fetch a document. Long keys make
  its scan read more pages than the documents it saves. With a first group of 4900 documents in 12600, keys
  of 0.3 to 2 KB run at 1.0 to 1.2 times the full scan's time; keys of 3
  KB, one to a leaf, at 1.8 times in memory (7.7 against 13.6 ms) and at
  2.5 times in a file (7.6 against 19.2 ms), where their leaves fill the
  default page cache. With a first group of a quarter those keys run at 1.1
  times, with one of an eighth at 0.6. Keys that spill only behind such a
  group lie beyond the leaves the measure walks and are not charged: with
  250 keys of 24 KB behind 4650 of 3 KB the plan takes 17 to 18 ms in
  memory and 24 to 27 in a file, against the full scan's 8.8;
- the page cache, which no plan prices. Where its entries are long a
  group-wise plan reads more pages than the full scan it is priced
  against, and under a cache smaller than those pages it is the slower.
  128 keys of 3 KB ahead of 896 small documents take 0.23 ms against the
  full scan's 0.39 ms with the default cache of 5000 pages, 0.66 ms with
  one of 128 pages and 0.78 ms with one of 64. 99 keys of 4.1 KB, as fast
  as the full scan with the default cache, take 1.13 and 1.53 times its
  time with those two;
- what a fetch costs against a scanned document. That is the model's as it
  is without the feature (`CostScanDoc`, which errs toward the index), and
  it can price a group-wise plan just below a full scan at a first group
  of nearly half the collection. With 8200 documents, 3800 of them (46%)
  in the first group with a body of 3 KB, that plan ran as fast as the full scan here
  (5.5 against 5.6 ms in memory, 5.7 against 5.7 in a file; with bodies of
  8 KB at 1.07 to 1.08 times its time) and took 1.15 to 1.40 times its
  time on another machine. The price of a spilt key, set above what the
  keys measured cost, can turn the plan to such a one from an index that
  orders more of the sort but holds long keys: with a `tag` of 4.1 KB in
  the 900 documents of that group's first `sub`, `Sort(g, sub, t).Limit(1)`
  is planned on `(g, display)` at 16184.1, where `(g, sub, tag)`, at
  17490.6 with its keys measured whole (`Explain` lists 16189.3, where the
  measure stopped), fetches 900 documents for its 3800 and takes 3.7 ms
  (3.8 in a file). With 800 such documents the plan is that index.

```
G = entries in a group                 // groupScan
S = entries read until the finished groups hold (LIMIT + OFFSET) / scanSel
  = Located + 1                                     // Located: the entries through the end
                                                    // of the group that holds the last of them
  = Located + ceil(rest / RestG) × RestG + 1 + Max  past the entries the tree is read for
  = Population                                      when the sketch rates the range to hold no more
SortCost = (rows / g) × boundedSortCost(g, TopK) + min(g, TopK) × CostMaterialize
           // rows and g: the entries of S − 1 and of G that pass the residual
           // a seek pays the smaller of that and boundedSortCost(range, TopK),
           // the sort of its whole range
KeyCost  = Σ length / 4092 × CostKeyPage  // over the keys of S that spill
Cost = seeks + (S − 1) × (CostDocFetch + CostFilter) + CostSeqRead + KeyCost + SortCost + CostGroupPlan
           // the entry that ends the scan is read and not fetched
```
`G` is 1 for a unique full key, and otherwise the sketch's size-biased mean group
(`IndexSketch.GroupProfile`: the second frequency moment over the entry
count, which stays accurate once values outnumber buckets). Without a sketch
it is SQLite's default for an index with no statistics (10 rows for the
first column, one fewer per column down to 5). The profile is a pass over
the level's buckets, read only for a need the probe does not count to its
end: what the probe counted is priced as counted.

A LIMIT reads the groups at the scan's entry side, not average ones, so
the entry that holds the limit's last row is located on the index tree
(`groupStat.read`, once per plan, candidate and need): from the scan's
first entry the cursor skips ahead to the last of the entries the limit
needs (`(LIMIT + OFFSET) / scanSel`, 1024 at most), a leaf at a time in
steps that grow from 4, and the group it lands in is read to its end. The
index holds one entry per document, so the entry that far in is the row
that far in. A whole index, or the range of one point, that the sketch
rates to hold no more entries than the limit needs is read whole wherever
its groups end: nothing is located for it, and it is sorted whole. The scan
ends there too: the row that fills the limit arms the
`GroupStop` above the scan, and the first entry of another group is read
and not fetched. A field most documents lack is then priced right in both
directions: its ascending sort starts with the documents that lack it and
costs that whole group, its descending sort starts at the distinct values.
A rare value that sorts just before a heavy one costs the heavy group, and
groups that hold the limit's rows stop the scan before it.

What the probe reads is bounded (`probeBudget`): 64 leaves, counting the
leaves its cursor leaves and the keys it reads, a leaf per 4096 bytes of
them. A key longer than a leaf is read as far as its leaf holds it
(`Cursor.KeyLocal`), none of its overflow pages, and ends the probe; where
what was read of it is the beginning of a bound's edge as well, the bound
holds it, as the seek that compared the whole key found. Where the entry
located is such a key and that part holds its grouping fields, the group is
sized by the sketch; where it does not hold them, the scan is not located
and the range is sorted whole. A shorter key that spills is read with its
overflow pages. What the keys of the scan cost it is measured apart from
the probe (`scanSpill`). The plan's
context ends the probe as it ends a scan, and its error ends the plan: the
verb returns it (`Plan.CtxErr`).
The probe's own seeks are few: one per bound it enters, one per piece of the
located group in another bound than its entry's, and a few more where a walk
runs past the tree's first or last entry and seeks back onto it (one per
step it halves there, ten at most); what a seek compares on its way down is
the btree's and is not counted. The group is counted from the located
entry, on along the scan and back against it, when its ends lie within 1024
entries: the step that leaves the group is halved until its last entry is
found. A longer one is sized by the sketch: the count of the bucket its
prefix falls in is its entries and those of the values that share the
bucket, so it bounds the group from above. A bound that holds fewer entries
than the limit needs is counted and the next one entered, as the scan
enters it; the pieces of the located group in the bound before its entry
are that group's too. The bounds are padded as the scan's chain pads them:
the endpoint the scan enters at whatever its length, the far one unless it
is longer than a leaf. A walk out of
budget is located where it ended and the rest of the need priced from the
sketch, as a need past 1024 entries is; what it could not count of the
group before that entry is taken as nothing for the group's size and as
everything the scan read for the need behind the group. A range holds at
least the entries the probe met in it, whatever it was rated at.

A need the probe does not count to its end (a limit or an offset past 1024
entries, a walk out of budget) is located as far as it was counted and the
rest priced from the sketch: whole groups of `RestG`, the mean group without
the fullest bucket, plus that bucket whole unless the located group falls in
it; `G` is then the located group or `RestG`. The heaviest group may begin
right where the count ended, and a scan priced without it would fetch it at
random where a full scan reads the collection in sequence. A group the
probe read to its end with no entry of the range behind it is the last one:
the scan reads its range whole, and the candidate is not one.

---

### Iterator Types

Iterators form a composable pipeline:

```
Source (leaf) → Transform → Transform → ... → Root
```

#### Leaf Iterators

| Iterator | Description |
|---|---|
| `FullScanIter` | Scans the data namespace sequentially. Optionally filters inline. Supports `Reverse` for descending id-order. |
| `IndexIter` | Scans an index namespace within bounds. Returns `(indexKey, docId)` pairs. |
| `CoverIter` | Point-lookups on a **unique** index. Each bound produces at most one result. |

#### Transform Iterators

| Iterator | Description |
|---|---|
| `GroupStop` | Sits right above the `IndexIter` in the seek and scan chains of a group-wise sort, and in no other chain. Passes every entry on until the sort arms it, then ends the stream at the first entry whose leading index fields differ from those of the entry yielded last, without yielding it. |
| `FetchIter` | Wraps an index iterator, fetches full documents by docId from data namespace. |
| `FilterIter` | Evaluates a `query.Filter` predicate on fetched documents. |
| `SortIter` | Collects upstream results and sorts in memory. When `TopK > 0`, uses a max-heap of size K to keep only the smallest K entries — O(N log K) instead of O(N log N), with O(K) entry memory instead of O(N). With `GroupFields > 0` the source orders the leading sort fields: it sorts one group of equal leading fields at a time and stops reading once the groups it yielded hold `TopK` rows. |
| `LimitIter` | Skips `Offset` results, returns at most `Limit` results. |
| `CanonicalKeyDedupIter` | Removes duplicate hits from single-field multi-key indexes by emitting each doc only at its canonical in-bound array value, the one whose entry the scan meets first. O(1) memory, streaming. |
| `SeenSetDedupIter` | Removes duplicate docId hits via a hash-set. O(distinct_results) memory. Used for compound multi-key indexes where canonical-key selection across compound tuples is non-trivial. |

#### Multi-Key Index Deduplication

Array-valued (multi-key) indexes store one entry per array element per document.
A `$in` or range query that matches multiple elements of the same document
therefore yields multiple `(key, docId)` hits for that document. Without dedup,
`Iter()` would surface duplicates and `Count()` would inflate.

The planner picks a dedup strategy by index shape:

| Index shape | Iterator | Memory | Notes |
|---|---|---|---|
| Single-field (`Fields[]` length 1) | `CanonicalKeyDedupIter` | O(1), streaming | Canonical = the doc's in-bound array value stored first in the index; a reverse scan uses the one stored last. |
| Compound (`Fields[]` length ≥ 2) | `SeenSetDedupIter` | O(distinct results) | `map[string]struct{}` of emitted docIds. |
| Scalar-only fields | no wrap | O(0) | No duplicates possible. |

Dedup is wired regardless of bound presence — a bound-less index scan
(pure `Sort("tags")` with no filter) still dupes on multi-key fields.
`CanonicalKeyDedupIter` treats empty bounds as "every element qualifies."

For `Count`, the covering-index fast path (direct entry count on the btree
cursor) is disabled whenever `len(idx.Bounds) > 1`, which is the universal
trigger for multi-key duplicate hits under point-lookup bounds.
Single-bound point counts remain safe because within-doc array dedup in
`index.go:insertKeys` guarantees at most one index entry per distinct value
per doc.

#### TopK Sort Optimization

When a query has both Sort and Limit (e.g. `.Sort("name").Limit(10).Offset(5)`), SortIter receives `TopK = Limit + Offset = 15`. Instead of collecting all N entries and sorting them:

1. Fill a max-heap with the first K entries
2. For each remaining entry: if smaller than heap max, replace and sift down; otherwise discard
3. After scanning all N docs, sort only the K heap entries

This reduces the final sort from O(N log N) to O(K log K) and keeps the entries slice at O(K) instead of O(N).

#### Plan Chains

**Full Scan**: `FullScanIter(filter) → [SortIter] → [LimitIter]`

**Full Scan (primary-key-sort)**: `FullScanIter(filter, reverse?) → [LimitIter]` — no SortIter needed

**Index Seek (unique point lookup)**: `CoverIter → [FilterIter] → [SortIter] → [LimitIter]`

**Index Seek (general)**: `IndexIter → FetchIter → [FilterIter] → [DedupIter] → [SortIter] → [LimitIter]`

**Index Scan (sort covered)**: `IndexIter → FetchIter → [FilterIter] → [DedupIter] → [LimitIter]`

**Index Scan (sort prefix covered)**: `IndexIter → GroupStop → [IndexFilterIter] → FetchIter → [FilterIter] → [DedupIter] → SortIter(group) → LimitIter`

`DedupIter` is one of `CanonicalKeyDedupIter` (single-field) or `SeenSetDedupIter` (compound); see the Multi-Key Index Deduplication section above.

---

### Full-text and vector plans

A `$text` predicate has two enforcement forms, chosen by cost (`text_plan.go`):

| form | chain | cost shape |
|---|---|---|
| driver | `FtsIter → Fetch → Filter → …` | `Σ df × CostFtsPosting` + consumed fetches |
| probe | `IdBounds/IndexIter → FtsProbeIter → Fetch → ScoreInject → Filter → …` | candidates × `(CostFtsProbeDoc + terms × CostFtsProbeTerm)` |

The driver walks the posting lists (cost is exact: per-term document
frequencies are read from the index at plan time) and additionally gates
candidates against the query's primary-key bounds before the fetch. The probe
verifies each candidate of another access path against the text index
individually. Both produce bit-identical matches and scores; when relevance
order is observable, `FtsProbeIter` runs in rank mode and re-emits matches in
the driver's `(score desc, IntDocID asc)` order. A `Count` whose residual is
covered by the probe's driver fetches no documents.

A list of ids has a probe form, a range of them has none. An ordered index scan
expects to pass the documents outside the range first, so under a narrow range
the driver is chosen, and its cost is that of all the postings however few
documents are in the range. Where the sort follows the ids (the newest ids by the
newest timestamp) the scan would have ended at once.

A `$knn` clause means "the K nearest among filter-passing documents". The ANN
driver (`VectorIter`) approximates this: it filters the candidates of a search,
and searches deeper while fewer than K pass, up to a bound. The probe form
(`knn_plan.go`, `VectorScoreIter`) enumerates the filter candidates from a
bounded access path, scores each stored vector directly, and keeps the exact K
nearest survivors — under a selective filter it is both cheaper and more
accurate, and the cost model switches automatically.

Index hints force plans in both selectors: the fts/vector index name boosts
the driver, the primary-key field name the pk probe, a secondary index name
its probe.

### IndexSketch

The `IndexSketch` (`sketch.go`) is a frequency sketch using `xxhash/v2` for cardinality estimation:

- **Buckets**: `[]uint64` of configurable size (default 1024)
- **Hashing**: `bucket = xxhash.Sum64(encodedValue) % size`
- **API**: `Increment`, `Decrement`, `Estimate`, `GroupProfile`, `InFullest`, `MarshalBinary`, `MarshalCompressed`, `UnmarshalBinary`, `Reset`
- **Storage**: Persisted under `stat_data:<coll>:<index>` in the `_system` namespace. Two encodings, and `UnmarshalBinary` reads both from any file:
  - `SK02` (`MarshalBinary`): every counter as 8 bytes, 8 KB per index field. Written to files of schema format 5, which releases before v2.5.0 open: they read any other bytes as legacy bucket counts. Also written, in any file, for a sketch above 131,072 buckets.
  - `SK03` (`MarshalCompressed`): per level, the counters as byte planes up to the widest count, under an S2 block. About 100 bytes for a near-empty sketch and 1 to 1.5 KB per level for a saturated one, so a row stays on a format 6 leaf up to three saturated levels. Written to files of schema format 6.
  - A row under neither tag is left unread: it gives the release no statistics rather than wrong ones, and the next save writes a tagged row over it. That covers the untagged bucket row builds before v2.0.0-alpha.13 wrote, and an encoding a later release adds.
  - The encoding is applied where a row is saved (a commit that changed the sketch, an index build). In memory a sketch is plain counters.
- **Multi-process sync**: Reloaded when `IsDataStale()` detects changes from another process
