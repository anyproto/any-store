package anystore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/qplanner"
	"github.com/anyproto/any-store/v2/internal/vindex"
)

// IndexKind selects the kind of index.
type IndexKind uint8

const (
	// IndexKindRange is the default B-tree range/equality index.
	IndexKindRange IndexKind = iota
	// IndexKindVector is an approximate-nearest-neighbour index over a vector
	// (embedding) field. Queried via Find() with a
	// `{field: {"$knn": {"$query": [...], "$k": N}}}` clause; results carry a
	// synthetic _distance field (see docs/vector-search.md).
	IndexKindVector
	// IndexKindFulltext is an inverted full-text index over one or more text
	// fields, queried with the $text operator and ranked by BM25. See
	// docs/fts/DESIGN.md.
	IndexKindFulltext
)

// VectorMetric selects the distance measure for a vector index.
type VectorMetric uint8

const (
	VectorCosine VectorMetric = iota
	VectorL2
	VectorDot
)

func (m VectorMetric) toVindex() vindex.Metric {
	switch m {
	case VectorL2:
		return vindex.L2
	case VectorDot:
		return vindex.Dot
	default:
		return vindex.Cosine
	}
}

// VectorQuantization selects how the index stores vectors.
type VectorQuantization uint8

const (
	// VectorQuantNone stores full float32 vectors (default).
	VectorQuantNone VectorQuantization = iota
	// VectorQuantInt8 stores scalar-quantized int8 vectors (~4x less storage /
	// page-cache RAM) at a small recall cost.
	VectorQuantInt8
)

func (q VectorQuantization) toVindex() vindex.Quantization {
	if q == VectorQuantInt8 {
		return vindex.QuantInt8
	}
	return vindex.QuantNone
}

// VectorMode selects the index strategy for a vector index.
type VectorMode uint8

const (
	// VectorModeBTree stores the full HNSW graph in the btree (default): lowest
	// RAM, multiprocess-safe writes, approximate search.
	VectorModeBTree VectorMode = iota
	// VectorModeHybrid is VectorModeBTree plus a RAM-resident copy of HNSW layer 0
	// for faster search; the btree remains the source of truth.
	VectorModeHybrid
	// VectorModeBruteForce stores no index data — the index is only a declaration
	// that a field is a vector. Search scans the collection and computes exact
	// distances: ~free writes, ~0 storage, exact (100%) recall, O(N) search.
	VectorModeBruteForce
	// vectorModeIVFPQ is the removed IVF-PQ mode. The value stays reserved so an
	// index an earlier version built in it is recognised: such an index is
	// quarantined at open (see loadVectorIndexAs) and can only be dropped.
	vectorModeIVFPQ
	// VectorModeIVFSQ is a btree-resident IVF index: vectors are partitioned into
	// nlist coarse cells (k-means) and each is stored under its cell(s) as an
	// int8 scalar-quantized full vector. Search probes a few cells — contiguous
	// btree range scans, no random graph traversal — scoring every record by exact
	// int8 distance; no re-rank. Only the coarse centroids are hot in RAM. Fast
	// writes (an insert assigns a cell and writes one record), approximate recall
	// set by NProbe. See VectorParams NList/NProbe/Closure.
	VectorModeIVFSQ
)

func (m VectorMode) String() string {
	switch m {
	case VectorModeHybrid:
		return "hybrid"
	case VectorModeBruteForce:
		return "brute"
	case vectorModeIVFPQ:
		return "ivfpq"
	case VectorModeIVFSQ:
		return "ivfsq"
	default:
		return "btree"
	}
}

// isIVF reports whether this mode is an IVF index (the internal/vivf backend).
func (m VectorMode) isIVF() bool { return m == VectorModeIVFSQ }

// isRemoved reports whether this mode once existed and was removed: the catalog
// may still describe an index in it, which no backend can serve.
func (m VectorMode) isRemoved() bool { return m == vectorModeIVFPQ }

// isBruteForce reports whether this mode keeps no on-disk index structure.
func (m VectorMode) isBruteForce() bool { return m == VectorModeBruteForce }

// VectorParams configures a vector (HNSW) index.
type VectorParams struct {
	// Field is the path to the embedding field (an array of numbers).
	Field string `json:"field"`
	// Dim is the embedding dimension, at most 4,294,967,295 (2^32-1).
	Dim int `json:"dim"`
	// M / EfConstruction / EfSearch tune the HNSW graph; 0 = sensible defaults.
	// M is at most 32,767 and EfConstruction and EfSearch at most 65,536.
	//
	// Creating an index (CreateIndex, or EnsureIndex of a name with no index)
	// refuses with ErrInvalidConfig, and creates nothing: an empty Field, a
	// Dim not above 0, a Metric, Quantization or Mode that is none of its
	// constants, a negative M, EfConstruction, EfSearch, NList, NProbe or
	// Closure, one past its bound in its field's doc, and a NaN
	// CompactRatio. The checks of Field, Dim and Mode run on every
	// definition; the others apply to an index being created only:
	// EnsureIndex of a definition identical to one in the catalog keeps that
	// index without them.
	M              int `json:"m,omitempty"`
	EfConstruction int `json:"efConstruction,omitempty"`
	EfSearch       int `json:"efSearch,omitempty"`
	// Metric is the distance measure (default cosine).
	Metric VectorMetric `json:"metric"`
	// Quantization selects the stored vector format of the HNSW modes (default
	// full float32). VectorModeIVFSQ always stores int8: the value has no effect
	// on its storage but stays part of the definition EnsureIndex compares.
	Quantization VectorQuantization `json:"quantization,omitempty"`
	// Mode selects the index strategy (default btree). See VectorMode.
	Mode VectorMode `json:"mode,omitempty"`
	// HybridCacheVectors, for VectorModeHybrid, also caches vectors in RAM (the
	// "vector tier") so layer-0 search avoids btree vector reads entirely — the
	// bulk of search cost. RAM ≈ liveVectors × recordSize (use int8 to keep it
	// small). Ignored unless Mode == VectorModeHybrid.
	HybridCacheVectors bool `json:"hybridCacheVectors,omitempty"`

	// CompactRatio enables automatic compaction of the HNSW graph. Deletes and
	// replaces only tombstone nodes; when tombstones reach CompactRatio × live
	// nodes, the index is rebuilt to reclaim them (dropping dead nodes, superseded
	// vectors, and re-densifying labels). 0 (the default), or any value not
	// above it, disables auto-compaction — the index is then only compacted via
	// Collection.CompactVectorIndex. NaN is refused.
	//
	// Choosing a value (measured — see TestVectorCompactThreshold): tombstoned
	// nodes are still traversed during search, so latency rises roughly linearly
	// with the deleted/live ratio (recall does NOT — it holds/improves as the live
	// set shrinks). Search latency degrades ~30% at a ratio of ~0.2–0.25, ~50% at
	// ~0.5, and ~2x at ~1.0 (steeper at larger N / higher dim). With
	// HybridCacheVectors, tombstones also inflate the RAM vector tier (it tracks
	// the label high-water mark, not the live set), so compaction reclaims RAM too.
	// A rebuild costs ~one re-insert of the live set, so the amortized compaction
	// cost per delete is ~insertCost / CompactRatio — i.e. a smaller ratio caps
	// latency tighter but rebuilds far more often. Balanced default: ~0.5. Use
	// ~0.25 only for read-latency-sensitive, delete-light workloads.
	//
	// Auto-compaction runs synchronously, in its own transaction, right after the
	// self-contained write that crosses the threshold — never inside a
	// caller-managed transaction. The rebuild is O(live) at ~850 nodes/s for dim
	// 768 (measured, see TestVectorCompactTiming): ~23 s to rebuild 19k live, ~45 s
	// for 38k. It surfaces as a latency spike on the triggering write, so for large
	// indexes prefer leaving this 0 and scheduling Collection.CompactVectorIndex in
	// a maintenance window.
	// Ignored for VectorModeBruteForce.
	//
	// For VectorModeIVFSQ, CompactRatio instead bounds *centroid drift*: IVF deletes
	// are physical (no tombstones), but the centroids are frozen at build, so as the
	// data distribution shifts the partition degrades. CompactRatio triggers an
	// automatic rebuild (re-train from the live set) when the drift score —
	// max(reconstruction-error ratio − 1, churn ratio) — reaches it. ~0.5 rebuilds
	// once the writes since the build reach half its size, or new data fits the
	// centroids ~50% worse; 0 disables auto-rebuild (use
	// Collection.CompactVectorIndex manually).
	CompactRatio float64 `json:"compactRatio,omitempty"`

	// IVF parameters (Mode == VectorModeIVFSQ only). Zero values pick defaults.
	//
	// NList is the number of coarse cells (k-means centroids); 0 ⇒ ~4·√N at build.
	// More cells = finer partition = fewer vectors scanned per probe, but more
	// centroids to compare and a larger training requirement. It is at most the
	// number of documents with a vector of the index's Dim when the index is
	// created (none is a refusal too), and at most 2^32-1.
	NList int `json:"nList,omitempty"`
	// NProbe is how many cells a search scans (the recall/speed dial), empty
	// ones not counted; 0 ⇒ 16. Higher = more recall, more cells scanned; at
	// most 2^32-1, and past NList it scans every cell. A search short of $k
	// rows, or with a filter on _distance, goes on to further cells.
	NProbe int `json:"nProbe,omitempty"`
	// Closure is the multi-assignment factor: each vector is placed in its Closure
	// nearest cells so boundary vectors are found at lower NProbe (SPANN closure).
	// 0/1 = single assignment, and at most 255. Every extra cell stores a full
	// int8 record, so the index grows ~Closure×; a higher NProbe is usually the
	// cheaper dial.
	Closure int `json:"closure,omitempty"`
}

// IndexInfo provides information about an index.
type IndexInfo struct {
	// Name is the name of the index. If empty, it will be generated
	// based on the fields (e.g., "name,-createdDate").
	Name string `json:"name"`

	// Fields are the fields included in the index. Each field can specify
	// ascending (e.g., "name") or descending (e.g., "-createdDate") order.
	Fields []string `json:"fields"`

	// Unique indicates whether the index enforces a unique constraint.
	Unique bool `json:"unique"`

	// Sparse indicates whether the index is sparse, indexing only documents
	// that carry every indexed field.
	//
	// Presence is existence, as in MongoDB: a field that is explicitly null is
	// present and is indexed under the null key; only a missing field keeps a
	// document out. The index therefore holds exactly the documents matching
	// {$exists: true} on each of its fields. A field a document built in Go
	// holds as a nil *anyenc.Value is stored as null and is present too.
	//
	// A COMPOUND sparse index diverges from MongoDB, which keeps a document
	// carrying ANY indexed field: here every indexed field must exist.
	//
	// Over a path through an array of objects the rule is per document: each
	// indexed field must exist in SOME element. Every key is then written
	// unless all of its fields are missing in that element —
	// {"a":[{"b":1},{"c":2}]} under (a.b, a.c) has keys (1, null) and
	// (null, 2) — so a document that matches through different elements is
	// still reachable by the seek on the leading field.
	//
	// As a consequence, the planner only uses a sparse index for a query that
	// guarantees every indexed field exists; otherwise it would silently drop
	// matching documents the index never stored. {$exists: true}, a range, an
	// equality to a non-null value, {$type: "null"} and {$ne: null} give that
	// guarantee; an equality to null, an $in holding null, {$exists: false}
	// and any other predicate that matches a missing field do not. A sibling
	// predicate that admits a missing field and bounds the same field takes
	// the index back out — {$exists: true, $eq: null} does not use it —
	// except a universal-leaf $ne (or a $ne inside an object-form $elemMatch
	// branch that itself guarantees the sub-field is present), whose bounds
	// hold a key the index wrote for every matching document.
	//
	// An index whose fields are all top-level provides its sort order; one
	// over a DOTTED path never does. A document fanning out through an array
	// of objects can keep a single key while its sort key is a missing leaf
	// (which sorts as null), so such a query always sorts the rows itself.
	//
	// For a unique sparse index, documents missing a field coexist freely,
	// since none of them are indexed; an explicit null is a value and is held
	// unique.
	Sparse bool `json:"sparse"`

	// Kind selects the index type (range by default, full-text, or vector).
	Kind IndexKind `json:"kind,omitempty"`

	// Fulltext configures a full-text index when Kind == IndexKindFulltext.
	Fulltext *FulltextParams `json:"fulltext,omitempty"`

	// Vector configures a vector index when Kind == IndexKindVector.
	Vector *VectorParams `json:"vector,omitempty"`
}

// FulltextParams configures a full-text index. All fields are optional; the
// zero value reproduces the default BM25 scoring. Per-field weights (Weights)
// and analyzer/stemming selection are reserved for a later version. The default
// analyzer (NFKC + case-fold + UAX#29 + CJK bigram) is used for all fields.
type FulltextParams struct {
	// Weights is the per-field BM25F boost, keyed by indexed field name (each key
	// must be one of IndexInfo.Fields). A field absent from the map has weight 1.0.
	// Mirrors MongoDB's text-index weights option, but scoring is BM25F: the
	// per-field term frequencies are combined as Σ weight_f · tf_f and then scored
	// with standard BM25 saturation + length normalization. Set at index creation;
	// changing a weight only changes ranking (no re-index needed — weights are read
	// at query time). Boosting e.g. {"title": 5} ranks title matches above body.
	Weights map[string]float64 `json:"weights,omitempty"`
	// B is the BM25 length-normalization parameter, in [0,1]. 0 ⇒ the default
	// 0.75. Lower values reduce the bias toward short documents (e.g. 0.4 is a
	// reasonable choice for a corpus of mixed-length notes); 0 disables length
	// normalization entirely — but note 0 is read as "use the default", so to
	// approach no normalization use a small value rather than exactly 0.
	B float64 `json:"b,omitempty"`
	// K1 is the BM25 term-frequency saturation parameter (>= 0). 0 ⇒ the default
	// 1.2. Higher values make repeated term occurrences count for more.
	K1 float64 `json:"k1,omitempty"`
}

func (i IndexInfo) createName() string {
	return strings.Join(i.Fields, ",")
}

// Index represents an index on a collection.
type Index interface {
	// Info returns the IndexInfo for this index.
	Info() IndexInfo

	// Len returns the length of the index as the transaction of ctx has it;
	// ErrIndexNotFound if that transaction has no index of this name.
	Len(ctx context.Context) (int, error)
}

func indexNsName(collName, indexName string) string {
	return "ix:" + collName + ":" + indexName
}

// newIndex binds an index of the collection, under the name collName that the
// view it is read from has for it. The captured identity is immutable
// afterwards (see the field comment).
func newIndex(c *collection, collName string, info IndexInfo, ns *btree.Namespace) (idx *index, err error) {
	idx = &index{
		info:       info,
		c:          c,
		ns:         ns,
		nsName:     indexNsName(collName, info.Name),
		catalogKey: indexKey(collName, info.Name),
		mkKey:      multikeyKey(ns.Name()),
	}
	if err = idx.init(); err != nil {
		return nil, err
	}
	return
}

type index struct {
	c    *collection
	info IndexInfo
	ns   *btree.Namespace

	fieldNames []string
	fieldPaths [][]string
	reverse    []bool

	// sketch is the WRITER-OWNED live selectivity sketch. It is mutated in place
	// ONLY by the single writer (putEntries/deleteEntries, a savepoint's
	// restoreImages, the writer's reloadLiveSketch, serialized by the btree
	// write lock and the cross-process WAL write lock) and marshaled by
	// persistSketches. No reader ever swaps or mutates it, so a concurrent
	// read-tx reload can never lose the writer's accumulated increments. The
	// writer replaces the object, under c.mu, only when the stored row has
	// another shape (reloadLiveSketch). It is published while a write tx
	// uses it, so it is also that tx's planner's view (reflects the tx's own
	// uncommitted inserts), unless a reader loaded a copy of its own since.
	sketch *qplanner.IndexSketch

	// sketchPub is the READER-VISIBLE published sketch — the per-index
	// analog of the collection's index set. The query path reads it lock-free via
	// loadPubSketch(); the advisory staleness tier decodes the disk bytes into
	// it on a stale READ (in place while it is a reader-owned object, into
	// sketchCopy while it is the live sketch — never into live); the writer
	// republishes its live object into it at commit (a pointer Store, no
	// clone). Non-nil once the index is published to readers.
	sketchPub atomic.Pointer[qplanner.IndexSketch]
	// sketchCopy is the reader-owned sketch the readers last decoded a
	// stored row into (collection.reloadPubSketch), kept while the live
	// sketch is the published one so that the next reader's load decodes
	// into it again instead of allocating. Nil until a reader loads a
	// stored row: after another process's commit, after an open that could
	// not read the row, or for a handle opened through a read transaction
	// whose snapshot was not exact for the change epoch. One more sketch
	// per index. Under c.mu.
	sketchCopy *qplanner.IndexSketch

	sketchBuf []byte
	// sketchImaged is the version of the savepoint whose scope holds the
	// newest pre-image of the live sketch (savepointTx.journalSketch), 0 for
	// none. Versions are never reused, so the marker of an ended savepoint
	// matches no open one and needs no reset.
	sketchImaged uint64

	cboInfo *qplanner.IndexInfo // cached CBO index info, built once during init

	// nsName and catalogKey are the identity of the generation this handle was
	// built from, captured at construction and immutable: the loader carries
	// a handle over to another version only under the same names
	// (loadRangeIndex). Rename clones carry the renamed identity
	// (cloneWithNs); handles from before a rename keep the old one.
	nsName     string
	catalogKey []byte
	// mkKey is the multikey-flag record's key, fixed with the namespace.
	mkKey []byte
	// format is the index format stamp of the catalog record this handle was
	// built from (indexFormatVersion at build). Part of the identity the
	// loader checks: a rebuild for a newer format keeps the name and
	// definition and may land on the same root page, so only the stamp tells
	// an older snapshot's index from the rebuilt one.
	format int
	// outdated: the stamp is not the current format and a later change
	// affects this index (indexFormatOutdated). Open rebuilds such indexes;
	// one seen afterwards (adopted from a peer, or left by a rebuild the
	// data defeated) is maintained but never planned (plannableIndexes).
	outdated bool
	// sketchModified flags the live sketch as holding unpersisted deltas
	// (markSketchModified).
	sketchModified bool

	rebound bool // some field was rebound for this document: keys dedup whole
	skipped bool // the sparse rule dropped a key of this document
	keyBuf  anyenc.Tuple
	keysBuf []anyenc.Tuple
	// keyBoundsBuf is parallel to keysBuf: keyBoundsBuf[k][L] is the byte offset
	// in keysBuf[k] just past field L's encoding, so keysBuf[k][:keyBoundsBuf[k][L]]
	// is the level-L prefix fed to the multi-level sketch.
	keyBoundsBuf [][]int
	// prevKeysBuf and prevKeyBoundsBuf hold the previous version's keys while
	// updateKeys compares them with keysBuf; read nowhere else.
	prevKeysBuf      []anyenc.Tuple
	prevKeyBoundsBuf [][]int
	// fields is writeValues' per-field scratch, indexed by field position and
	// reset once per document (resetFields).
	fields      []fieldScratch
	rebinds     []rebind        // stack of rebound fields across nested fan-outs
	shared      int             // later fields currently rebound: level dedup is off
	valBuf      []*anyenc.Value // stack of a leaf array's index values
	fullKeyBuf  anyenc.Tuple    // reusable buffer for full keys (key+docId)
	seekBuf     anyenc.Tuple    // reusable buffer for unique constraint seek results
	uniqSeekBuf anyenc.Tuple    // reusable buffer for the padded unique-probe seek key
	mkBuf       []byte          // reusable buffer for the multikey-flag check-and-put read
}

// loadPubSketch returns the published reader snapshot. Lock-free; the pointer
// stays valid for the caller's transaction. A concurrent reload may decode
// newer bytes into this object or swap a new one in: plan-time estimates
// only, see IndexSketch. Mirrors collection.loadIndexes().
func (idx *index) loadPubSketch() *qplanner.IndexSketch { return idx.sketchPub.Load() }

// storePubSketch publishes a reader snapshot. Callers hold c.mu (publisher
// serialisation, like storeIndexes) or the btree write lock
// (commonTx.settleSketches); readers need no lock.
func (idx *index) storePubSketch(s *qplanner.IndexSketch) { idx.sketchPub.Store(s) }

// markSketchModified flags the live sketch as holding unpersisted deltas and
// lists the collection for the commit persist and the begin-time rebase.
func (idx *index) markSketchModified() {
	idx.sketchModified = true
	idx.c.markSketchDirty()
}

// sketchWrite precedes the sketch mutations of one entry write (putEntries,
// deleteEntries): inside a savepoint it journals the live sketch, so the
// savepoint's rollback restores it, then flags it modified, and the live
// sketches are the transaction's (collection.sketchTx). A write
// transaction of the db carries itself in the btree transaction's Aux
// slot; a bare btree transaction journals nothing.
func (idx *index) sketchWrite(tx *btree.WriteTx) {
	if t, _ := tx.Aux().(*commonTx); t != nil {
		t.journalSketch(idx)
		idx.c.sketchTx = t.sketchTx
	}
	idx.markSketchModified()
}

// cloneWithNs returns a copy of the index bound to a different namespace
// handle; Rename publishes clones copy-on-write (via storeIndexes) because
// concurrent readers access idx.ns lock-free, so the field can't be mutated
// in place. Field-by-field, not a struct copy (sketchPub is an atomic).
// The live sketch pointer is SHARED with the original: the single writer is
// the only mutator, and after storeIndexes the writer path loads the clone.
// Scratch buffers start zero and regrow lazily.
func (idx *index) cloneWithNs(ns *btree.Namespace, nsName string, catalogKey []byte) *index {
	n := &index{
		c:              idx.c,
		info:           idx.info,
		ns:             ns,
		nsName:         nsName,
		catalogKey:     catalogKey,
		mkKey:          multikeyKey(ns.Name()),
		format:         idx.format,
		outdated:       idx.outdated,
		fieldNames:     idx.fieldNames,
		fieldPaths:     idx.fieldPaths,
		reverse:        idx.reverse,
		sketch:         idx.sketch,
		sketchModified: idx.sketchModified,
		sketchImaged:   idx.sketchImaged,
	}
	n.initScratch()
	// cboInfo embeds the namespace handle — rebuild it around the new one.
	cbo := *idx.cboInfo
	cbo.Ns = ns
	n.cboInfo = &cbo
	n.sketchPub.Store(idx.loadPubSketch())
	return n
}

func validateIndexField(s string) (err error) {
	if s == "" || s == "-" {
		return fmt.Errorf("index field is empty")
	}
	if strings.HasPrefix(s, "$") {
		return fmt.Errorf("invalid index field name: %s", s)
	}
	return nil
}

func parseIndexField(s string) (fields []string, reverse bool) {
	if strings.HasPrefix(s, "-") {
		return strings.Split(s[1:], "."), true
	}
	return strings.Split(s, "."), false
}

func (idx *index) init() (err error) {
	for _, field := range idx.info.Fields {
		fields, reverse := parseIndexField(field)
		if slices.Contains(fields, "") {
			return fmt.Errorf("invalid index field: '%s'", field)
		}
		idx.fieldNames = append(idx.fieldNames, strings.Join(fields, "."))
		idx.fieldPaths = append(idx.fieldPaths, fields)
		idx.reverse = append(idx.reverse, reverse)
	}
	idx.initScratch()

	// Build cached CBO index info once (avoids per-query allocation)
	sharedFrom := len(idx.fieldPaths)
	for j := 1; j < len(idx.fieldPaths) && sharedFrom == len(idx.fieldPaths); j++ {
		for i := 0; i < j; i++ {
			if idx.fieldPaths[i][0] == idx.fieldPaths[j][0] {
				sharedFrom = j
				break
			}
		}
	}
	idx.cboInfo = &qplanner.IndexInfo{
		Name:       idx.info.Name,
		FieldNames: idx.fieldNames,
		FieldPaths: idx.fieldPaths,
		Reverse:    idx.reverse,
		Unique:     idx.info.Unique,
		Sparse:     idx.info.Sparse,
		Ns:         idx.ns,
		PrimaryKey: idx.c.primaryKey,
		SharedFrom: sharedFrom,
	}
	return nil
}

func (idx *index) Info() IndexInfo {
	return idx.info
}

// Len counts the entries of the index of this name as the transaction of ctx
// has it: an Index stands for a name, not for the trees one schema version
// bound to it.
func (idx *index) Len(ctx context.Context) (count int, err error) {
	err = idx.c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		s, txErr := idx.c.resolve(tx)
		if txErr != nil {
			return txErr
		}
		for _, cur := range s.indexes {
			if cur.info.Name == idx.info.Name {
				count, txErr = tx.Count(cur.ns)
				return txErr
			}
		}
		return ErrIndexNotFound
	})
	return
}

// insertKeys inserts index entries for the given item into the index namespace.
func (idx *index) insertKeys(tx *btree.WriteTx, it item) error {
	idx.fillKeysBuf(it)
	return idx.putEntries(tx, idx.c.appendId(nil, it.Value()))
}

// putEntries writes the entries of the document whose keys fill keysBuf; id
// is its primary key. Both unique and non-unique indexes use
// key=Tuple(fields..., docId). For unique indexes, a single-shot SeekKey +
// prefix check enforces the constraint.
//
// Per-entry value (1 byte bitmask, see qplanner.IndexEntryFlagMultiKey):
//   - len(idx.keysBuf) > 1 → IndexValueMultiKey (this doc has >1 entries here)
//   - len(idx.keysBuf) == 1 → IndexValueScalar  (this is this doc's only entry)
//
// Lets the multi-bound covering-count fast path stream-count scalar entries
// without a hash set; only multi-key entries pay the dedup cost. Reversible
// per-doc: an array shrinking from 3 elements to 1 next time round will see
// its single new entry written with IndexValueScalar.
func (idx *index) putEntries(tx *btree.WriteTx, id []byte) error {
	if idx.sketch != nil {
		idx.sketchWrite(tx)
	}
	entryValue := qplanner.IndexValueScalar
	if len(idx.keysBuf) > 1 {
		entryValue = qplanner.IndexValueMultiKey
	}
	// Persist the sticky INDEX-LEVEL multikey flag in this same tx, so any
	// snapshot that can see these entries sees the flag. entryValue above is
	// per entry and stays Scalar for the lone key a sparse index kept of a
	// fanning-out doc: it is still this doc's only one.
	if idx.fansOut() {
		if err := idx.markMultiKey(tx); err != nil {
			return err
		}
	}

	prevKi := -1
	for ki, key := range idx.keysBuf {
		idx.fullKeyBuf = append(idx.fullKeyBuf[:0], key...)
		idx.fullKeyBuf = append(idx.fullKeyBuf, id...)

		if idx.info.Unique {
			// Escape-aware duplicate probe: a bare HasPrefix would match an
			// entry whose last field value extends this key's value with an
			// escaped NUL ("a" vs "a\x00b") and report a false
			// ErrUniqueConstraint; for an inverted tail field those
			// continuation entries (key+0x00...) also sort BEFORE a real
			// duplicate (key+docIdTag, tag >= 0x01) and would shadow it, so
			// the seek starts at key+0x01 to hop over them.
			lastInverted := len(idx.reverse) > 0 && idx.reverse[len(idx.reverse)-1]
			seekKey := key
			if lastInverted {
				idx.uniqSeekBuf = append(append(idx.uniqSeekBuf[:0], key...), 0x01)
				seekKey = idx.uniqSeekBuf
			}
			var err error
			idx.seekBuf, err = tx.AppendSeekKey(idx.ns, seekKey, idx.seekBuf[:0])
			if err != nil {
				// ErrKeyNotFound: no key at or after the value, so no
				// duplicate. A seek that failed found none and ruled none
				// out: it seeks the bare value and the Put below the full
				// key, which at a divider can take different paths down the
				// tree. The divider sorts after the value and not after the
				// full key when it was made from an entry of the same value
				// with a smaller document id, the last of the left leaf (or
				// the first of the right one, in files of releases up to
				// v2.7.0). The probe goes left of it then and the Put right,
				// so the Put can succeed where the probe failed. As SQLite's
				// OP_NoConflict, which aborts on a failed seek before it
				// looks at the seek's result (vdbe.c:5414).
				if err != btree.ErrKeyNotFound && !errors.Is(err, btree.ErrKeyNotFound) {
					return err
				}
			} else if qplanner.HasExactFieldPrefix(idx.seekBuf, key, lastInverted) {
				if !bytes.Equal(idx.seekBuf, idx.fullKeyBuf) {
					return ErrUniqueConstraint
				}
				continue // same doc, idempotent: leave prevKi (sketch already counted it)
			}
		}

		if err := tx.Put(idx.ns, idx.fullKeyBuf, entryValue); err != nil {
			return err
		}
		if idx.sketch != nil {
			idx.applySketch(idx.keysBuf, idx.keyBoundsBuf, ki, prevKi, true)
		}
		prevKi = ki
	}
	if idx.sketch != nil {
		idx.sketch.IncrementDocCount()
	}
	return nil
}

// fansOut reports whether the document whose keys fill keysBuf has several
// values at an indexed field: several keys (a non-empty array there), or the
// single key a sparse index kept while it dropped the other elements' keys.
// Either way the index is not scalar any more (markMultiKey).
func (idx *index) fansOut() bool {
	return len(idx.keysBuf) > 1 || (idx.skipped && len(idx.keysBuf) == 1)
}

// markMultiKey persists the sticky one-way index-level multikey flag in the
// SAME write tx that commits this doc's fan-out entries: any snapshot that can
// see the entries sees the flag, which is what lets plan-time tight-bounds
// gating read it from the query's own read tx with no coherence protocol.
//
// Check-and-put against the tx's own view — deliberately NO in-memory latch:
// a commit-time latch goes stale under savepoint partial rollback (the nested
// tx's record write reverts while the outer tx commits) and under peer
// drop+recreate with live-object reuse, silently leaving a scalar record over
// committed fan-out entries. The record itself rolls back with the entries,
// which is exactly the consistent outcome. deleteKeys never clears the flag
// (older snapshots may still hold fanned-out entries); drop+recreate resets.
func (idx *index) markMultiKey(tx *btree.WriteTx) error {
	key := idx.mkKey
	var err error
	idx.mkBuf, err = tx.AppendValue(idx.c.db.systemNS, key, idx.mkBuf[:0])
	if err == nil && len(idx.mkBuf) == 1 && idx.mkBuf[0] == mkValMultiKey[0] {
		return nil // already flagged in this tx's view
	}
	// An absent record (an index older than the flag) is set like a scalar
	// one; a read that failed is the write's error.
	if err != nil && err != btree.ErrKeyNotFound && !errors.Is(err, btree.ErrKeyNotFound) {
		return err
	}
	return tx.Put(idx.c.db.systemNS, key, mkValMultiKey)
}

// isScalarProven reports whether this index provably contains no fan-out
// (multi-key) entries IN THE GIVEN SNAPSHOT: an explicit scalar-so-far marker
// written at index creation and never flipped by a fan-out write. An absent
// record (index built before the flag existed) or a multikey value means
// "assume fan-out" — tight seek bounds must not be used. The flag travels in
// the same tx as the entries (markMultiKey), so reading it through the query's
// read tx is exact for that snapshot, including across processes.
func (idx *index) isScalarProven(tx *btree.ReadTx) bool {
	// The record is one byte; read it into a stack buffer, no copy.
	var buf [1]byte
	v, err := tx.AppendValue(idx.c.db.systemNS, idx.mkKey, buf[:0])
	return err == nil && len(v) == 1 && v[0] == mkValScalar[0]
}

// deleteKeys deletes index entries for the given item from the index namespace.
// Both unique and non-unique indexes use key=Tuple(fields..., docId).
func (idx *index) deleteKeys(tx *btree.WriteTx, it item) error {
	idx.fillKeysBuf(it)
	return idx.deleteEntries(tx, idx.keysBuf, idx.keyBoundsBuf, idx.c.appendId(nil, it.Value()))
}

// deleteEntries deletes the entries of the document with primary key id whose
// keys and sketch bounds are given: a filled key set, live or previous.
func (idx *index) deleteEntries(tx *btree.WriteTx, keys []anyenc.Tuple, bounds [][]int, id []byte) error {
	if idx.sketch != nil {
		idx.sketchWrite(tx)
	}
	prevKi := -1
	for ki, key := range keys {
		idx.fullKeyBuf = append(idx.fullKeyBuf[:0], key...)
		idx.fullKeyBuf = append(idx.fullKeyBuf, id...)
		if err := tx.Delete(idx.ns, idx.fullKeyBuf); err != nil {
			if !errors.Is(err, btree.ErrKeyNotFound) {
				return err
			}
			// An absent key was never counted: leave the sketch alone. A
			// sparse index holding no entry for an explicit null is the
			// shape this happens on.
			continue
		}
		if idx.sketch != nil {
			idx.applySketch(keys, bounds, ki, prevKi, false)
		}
		prevKi = ki
	}
	if idx.sketch != nil {
		idx.sketch.DecrementDocCount()
	}
	return nil
}

// updateKeys moves a document's entries from the keys of its previous
// version, prevIt, to those of it; id is the primary key both share (update
// rejects a change of it first). An index whose key sequence the update
// leaves unchanged is not written: no entry is deleted or put, the sketch
// keeps its counts and the collection does not join db.sketchDirty.
//
// SQLite's UPDATE skips such an index the same way: sqlite3Update (update.c)
// leaves aRegIdx[i] zero for an index none of whose columns the statement
// assigns (indexColumnIsBeingUpdated), unless the key changes or a foreign
// key or a partial-index clause depends on the assignment, and
// sqlite3GenerateRowIndexDelete (delete.c), sqlite3GenerateConstraintChecks
// and sqlite3CompleteInsertion (insert.c) pass it by. The test differs on
// purpose: update receives whole documents and a query.Modifier is
// arbitrary code, so there are no assigned columns to inspect; the keys are
// compared instead, as vectorIndex.update compares the embedding and
// ftsIndex.updateDoc the token streams. It is exact where SQLite's is
// conservative: a field set to the value it held writes nothing.
//
// The sequences are compared in order, so a reordered array takes the
// delete-and-put path. Bounds are not compared: they are the field
// boundaries of the key bytes. Nor is skipped: it changes no entry, only
// whether the document fans out, so the multikey marker is checked here as
// putEntries checks it. Nothing is repaired on this path: a missing entry or
// a legacy entry without its value byte stays until an update changes the
// keys or the index is rebuilt.
func (idx *index) updateKeys(tx *btree.WriteTx, prevIt, it item, id []byte) (err error) {
	idx.fillKeysBuf(prevIt)
	// Swap the headers only: writeKey copies each key into the entry's own
	// slice, so the two sets never share entries.
	idx.keysBuf, idx.prevKeysBuf = idx.prevKeysBuf, idx.keysBuf
	idx.keyBoundsBuf, idx.prevKeyBoundsBuf = idx.prevKeyBoundsBuf, idx.keyBoundsBuf
	idx.fillKeysBuf(it)
	if idx.keysUnchanged() {
		if idx.fansOut() {
			err = idx.markMultiKey(tx)
		}
	} else if err = idx.deleteEntries(tx, idx.prevKeysBuf, idx.prevKeyBoundsBuf, id); err == nil {
		// Delete first: a key both versions hold is deleted and put back;
		// the other order would delete the entry just put.
		err = idx.putEntries(tx, id)
	}
	// fillKeysBuf polices only the live slot.
	if cap(idx.prevKeysBuf) > keysBufKeep {
		idx.prevKeysBuf, idx.prevKeyBoundsBuf = nil, nil
	}
	return err
}

// keysUnchanged reports whether the previous and the live key sets are the
// same sequence.
func (idx *index) keysUnchanged() bool {
	if len(idx.prevKeysBuf) != len(idx.keysBuf) {
		return false
	}
	for i, key := range idx.keysBuf {
		if !bytes.Equal(key, idx.prevKeysBuf[i]) {
			return false
		}
	}
	return true
}

// applySketch increments (inc) or decrements the multi-level sketch for entry
// ki of the key set keys/bounds, deduping each prefix level it shares with the
// previously processed entry prevKi (-1 = none). writeValues' DFS emits keys
// with equal shallow prefixes contiguously, so a deeper multikey (array) field
// that fans one document into several entries does not inflate the shallow
// levels — the level it diverges at and below are bumped, the unchanged
// shallow prefixes are skipped. A missed duplicate could only over-count,
// never under-count, matching the sketch's existing collision bias.
func (idx *index) applySketch(keys []anyenc.Tuple, bounds [][]int, ki, prevKi int, inc bool) {
	key := keys[ki]
	kb := bounds[ki]
	for L := 0; L < len(kb); L++ {
		if prevKi >= 0 {
			pe := bounds[prevKi][L]
			if pe == kb[L] && bytes.Equal(key[:kb[L]], keys[prevKi][:pe]) {
				continue // same level-L prefix as previous entry: already applied
			}
		}
		if inc {
			idx.sketch.Increment(L, key[:kb[L]])
		} else {
			idx.sketch.Decrement(L, key[:kb[L]])
		}
	}
}

// writeKey appends the key being built and reports whether it was written:
// a sparse index skips a key whose fields are all missing.
func (idx *index) writeKey() bool {
	if idx.info.Sparse {
		any := false
		for i := range idx.fields {
			if idx.fields[i].present {
				any = true
				idx.fields[i].seen = true
			}
		}
		if !any {
			idx.skipped = true
			return false
		}
	}
	if idx.rebound {
		for _, k := range idx.keysBuf {
			if bytes.Equal(k, idx.keyBuf) {
				return true
			}
		}
	}
	nl := len(idx.keysBuf) + 1
	idx.keysBuf = slices.Grow(idx.keysBuf, nl)[:nl]
	idx.keysBuf[nl-1] = append(idx.keysBuf[nl-1][:0], idx.keyBuf...)
	idx.keyBoundsBuf = slices.Grow(idx.keyBoundsBuf, nl)[:nl]
	bounds := idx.keyBoundsBuf[nl-1][:0]
	for i := range idx.fields {
		bounds = append(bounds, idx.fields[i].curBound)
	}
	idx.keyBoundsBuf[nl-1] = bounds
	return true
}

// writeValues appends, for field i, one key per value the field stores for
// this document, each continued into field i+1 depth-first, and reports
// whether any full key was written. A sparse index skips a key whose fields
// are all missing, and drops the document when some field is missing in
// every key (fillKeysBuf).
//
// Field i resolves from fields[i].root at segment .consumed (the whole document
// at segment 0 unless an earlier field rebound it — see resolveField): a
// path through an array of objects fans out one entry per element, like a
// leaf array does, and fields that run through the SAME array iterate it
// together, one key per element, never as a cross product.
func (idx *index) writeValues(i int) bool {
	if i == len(idx.fieldPaths) {
		return idx.writeKey()
	}
	idx.fields[i].keyPrefix = len(idx.keyBuf)
	root, seg := idx.fields[i].root, idx.fields[i].consumed
	// One scalar leaf — the common field — needs no fan-out bookkeeping.
	if leaf, single := root.GetLeaf(idx.fieldPaths[i][seg:]...); single && (leaf == nil || leaf.Type() != anyenc.TypeArray) {
		idx.fields[i].dedup = false
		return idx.emitLeaf(i, anyenc.Leaf{Value: leaf})
	}
	// Several values under one prefix (an array, or fan-out) may repeat —
	// {"a":[{"b":1},{"b":1}]} — and must yield one entry.
	idx.fields[i].dedup = true
	idx.fields[i].uniq = idx.fields[i].uniq[:0]
	return idx.resolveField(i, root, seg)
}

// resolveField walks field i's path from segment seg at v and emits every
// leaf (anyenc.Value.AppendLeaves semantics). At an array met by a
// non-numeric segment, every later field whose path reaches this same array
// is rebound to the element being visited, so its own walk continues inside
// that element — MongoDB's key generation for fields sharing an array. A
// non-object element is a missing leaf for all of them, as in path matching.
func (idx *index) resolveField(i int, v *anyenc.Value, seg int) bool {
	path := idx.fieldPaths[i]
	for ; seg < len(path); seg++ {
		if v == nil {
			return idx.emitLeaf(i, anyenc.Leaf{})
		}
		switch v.Type() {
		case anyenc.TypeObject:
			v = v.Get(path[seg])
		case anyenc.TypeArray:
			arr, _ := v.Array()
			if n, ok := anyenc.ParseIndexSegment(path[seg]); ok {
				if n < 0 || n >= len(arr) {
					return idx.emitLeaf(i, anyenc.Leaf{})
				}
				v = arr[n]
				if seg == len(path)-1 {
					return idx.emitLeaf(i, anyenc.Leaf{Value: v, Positional: true})
				}
				continue
			}
			if len(arr) == 0 {
				return idx.emitLeaf(i, anyenc.Leaf{})
			}
			mark := len(idx.rebinds)
			shared := 0
			for j := i + 1; j < len(idx.fieldPaths); j++ {
				if idx.sharesArray(j, i, seg) {
					idx.rebinds = append(idx.rebinds, rebind{j, idx.fields[j].root, idx.fields[j].consumed})
					shared++
				}
			}
			// Field i's own context moves into the element too, so a deeper
			// fan-out compares later fields against where this walk stands.
			idx.rebinds = append(idx.rebinds, rebind{i, idx.fields[i].root, idx.fields[i].consumed})
			idx.shared += shared
			if shared > 0 {
				idx.rebound = true
			}
			wrote := false
			for _, el := range arr {
				// An element that cannot carry the path (scalar, null, nested
				// array) is a missing leaf for every field bound to it: a nil
				// root keeps a later field from walking into a nested array.
				isObj := el.Type() == anyenc.TypeObject
				elRoot := el
				if !isObj {
					elRoot = nil
				}
				for _, rb := range idx.rebinds[mark:] {
					idx.fields[rb.field].root, idx.fields[rb.field].consumed = elRoot, seg
				}
				var ok bool
				if isObj {
					ok = idx.resolveField(i, el, seg)
				} else {
					ok = idx.emitLeaf(i, anyenc.Leaf{})
				}
				wrote = wrote || ok
			}
			for _, rb := range idx.rebinds[mark:] {
				idx.fields[rb.field].root, idx.fields[rb.field].consumed = rb.root, rb.consumed
			}
			clear(idx.rebinds[mark:])
			idx.rebinds = idx.rebinds[:mark]
			idx.shared -= shared
			return wrote
		default:
			return idx.emitLeaf(i, anyenc.Leaf{})
		}
	}
	return idx.emitLeaf(i, anyenc.Leaf{Value: v})
}

// fieldScratch is one index field's state while writeValues builds a
// document's keys. Laid out widest first — pointer, slice header, ints, then
// the bools — so it packs into 64 bytes with no interior padding.
type fieldScratch struct {
	root      *anyenc.Value  // value the field resolves from (rebound inside a shared array)
	uniq      []anyenc.Tuple // values already written under the current prefix, each with a trailing presence byte
	consumed  int            // path segments already resolved by root
	keyPrefix int            // len(keyBuf) at this field's level
	curBound  int            // len(keyBuf) past this field's value in the key being built
	dedup     bool           // the values under one prefix may repeat
	present   bool           // the leaf behind the key being built exists
	seen      bool           // some key of this document had the field present
}

// rebind records a later field's root before an array fan-out rebinds it to
// the element under visit.
type rebind struct {
	field    int
	root     *anyenc.Value
	consumed int
}

// sharesArray reports whether field j, resolved from the same root and
// segment as field i, reaches the array field i fans out on at segment seg
// and continues into its elements (a numeric segment there would index the
// array instead, and a path ending at the array names the array itself).
// Field i's root is never nil here: writeValues emits a nil root's missing
// leaf without a walk, so two nil roots never compare as one array.
func (idx *index) sharesArray(j, i, seg int) bool {
	pj, pi := idx.fieldPaths[j], idx.fieldPaths[i]
	if len(pj) <= seg || idx.fields[j].root != idx.fields[i].root || idx.fields[j].consumed != idx.fields[i].consumed {
		return false
	}
	for k := idx.fields[i].consumed; k < seg; k++ {
		if pj[k] != pi[k] {
			return false
		}
	}
	_, numeric := anyenc.ParseIndexSegment(pj[seg])
	return !numeric
}

// emitLeaf writes field i's index values for one leaf — the value, or each
// element followed by the array itself for a non-positional array leaf
// (anyenc.AppendIndexValues) — each continued into field i+1.
func (idx *index) emitLeaf(i int, l anyenc.Leaf) bool {
	var one [1]*anyenc.Value
	vals := one[:]
	one[0] = l.Value
	vb := len(idx.valBuf)
	if l.Value != nil && l.Value.Type() == anyenc.TypeArray && !l.Positional {
		if arr, _ := l.Value.Array(); len(arr) > 0 {
			idx.valBuf = append(idx.valBuf, arr...)
			idx.valBuf = append(idx.valBuf, l.Value)
			vals = idx.valBuf[vb:]
		}
	}

	// Reverse-flagged fields are stored bitwise-inverted so a single forward
	// index scan yields the field's declared (descending) order; readers skip
	// such fields via the inverted-tag length path in anyenc.parseValue. The
	// docId suffix appended later (putEntries/deleteEntries) and the per-entry
	// value flag are NEVER inverted. Inversion is a bijection, so the unique
	// dedup (isUnique) and unique-constraint seek still compare correctly.
	reverse := i < len(idx.reverse) && idx.reverse[i]
	k := idx.keyBuf[:idx.fields[i].keyPrefix]
	wrote := false
	for _, v := range vals {
		if reverse {
			idx.keyBuf = anyenc.Tuple(k).AppendInverted(v)
		} else {
			idx.keyBuf = v.MarshalTo(k)
		}
		// Presence is the leaf's existence: an explicit null is present, and
		// an element of a present array leaf is one of its entries.
		present := l.Value != nil
		// A value's subtree is fixed by the value alone only while no later
		// field is rebound (it then resolves from its own root either way);
		// under a rebind two equal values can head different keys, and
		// writeKey dedups the whole key instead.
		if idx.fields[i].dedup && idx.shared == 0 {
			switch idx.noteValue(i, idx.keyBuf, present) {
			case valueRepeat:
				continue
			case valueNowPresent:
				// The keys under this value may exist already, written
				// through another field's presence: dedup them whole.
				idx.rebound = true
			}
		}
		idx.fields[i].present = present
		idx.fields[i].curBound = len(idx.keyBuf)
		if idx.writeValues(i + 1) {
			wrote = true
		}
	}
	// Clear the frame before cutting it: the buffer outlives the document.
	clear(idx.valBuf[vb:])
	idx.valBuf = idx.valBuf[:vb]
	return wrote
}

// keysBufKeep bounds the entry buffers kept between documents: a document
// that fans out into more entries than this hands its buffers back.
const keysBufKeep = 4096

func (idx *index) fillKeysBuf(it item) {
	if cap(idx.keysBuf) > keysBufKeep {
		idx.keysBuf, idx.keyBoundsBuf = nil, nil
	}
	idx.keysBuf = idx.keysBuf[:0]
	idx.keyBoundsBuf = idx.keyBoundsBuf[:0]
	idx.keyBuf = idx.keyBuf[:0]
	doc := it.Value()
	idx.rebound = false
	idx.skipped = false
	idx.resetFields(doc)
	wrote := idx.writeValues(0)
	if wrote && idx.info.Sparse {
		// A sparse index holds a document only when every field exists
		// somewhere in it.
		for i := range idx.fields {
			wrote = wrote && idx.fields[i].seen
		}
	}
	if !wrote {
		idx.keysBuf = idx.keysBuf[:0]
		idx.keyBoundsBuf = idx.keyBoundsBuf[:0]
	}
	idx.resetFields(nil)
}

// initScratch sizes the per-field scratch (indexed by field position, never
// appended).
func (idx *index) initScratch() {
	idx.fields = make([]fieldScratch, len(idx.fieldPaths))
}

// resetFields starts every field at doc, segment 0, with nothing seen and
// no dedup set; the dedup buffers keep their capacity.
func (idx *index) resetFields(doc *anyenc.Value) {
	for i := range idx.fields {
		f := &idx.fields[i]
		*f = fieldScratch{root: doc, uniq: f.uniq[:0]}
	}
}

// noteValue outcomes.
const (
	valueNew        = iota // first occurrence under the current prefix
	valueRepeat            // seen before: its keys are already built
	valueNowPresent        // seen before only through missing leaves, now through one that exists
)

// noteValue records field i's encoded value k under the current prefix. A
// missing leaf and an explicit null encode alike, yet only the null makes a
// sparse index hold the key, so a value first met through a missing leaf is
// built again when a leaf that exists carries it. Each recorded value ends in
// a presence byte.
func (idx *index) noteValue(i int, k anyenc.Tuple, present bool) int {
	f := &idx.fields[i]
	for _, ek := range f.uniq {
		last := len(ek) - 1
		if bytes.Equal(k, ek[:last]) {
			if idx.info.Sparse && present && ek[last] == 0 {
				ek[last] = 1
				return valueNowPresent
			}
			return valueRepeat
		}
	}
	var flag byte
	if present {
		flag = 1
	}
	nl := len(f.uniq) + 1
	f.uniq = slices.Grow(f.uniq, nl)[:nl]
	f.uniq[nl-1] = append(append(f.uniq[nl-1][:0], k...), flag)
	return valueNew
}

func (idx *index) Close() (err error) {
	return
}
