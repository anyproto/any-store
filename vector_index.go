package anystore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/anyenc/anyencutil"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/qplanner"
	"github.com/anyproto/any-store/v2/internal/vecf"
	"github.com/anyproto/any-store/v2/internal/vindex"
	"github.com/anyproto/any-store/v2/internal/vivf"
	"github.com/anyproto/any-store/v2/query"
)

// vectorIndex wraps a btree-resident HNSW (internal/vindex) and bridges it to
// any-store documents: it extracts the embedding from the document's vector
// field and keys the graph by the document id. It mutates inside the collection
// write transaction, exactly like the range index's insertKeys/deleteKeys.
type vectorIndex struct {
	c            *collection
	info         IndexInfo
	fieldPath    []string
	dim          int
	compactRatio float64
	mode         VectorMode
	// unsupported marks an index the catalog describes in a removed mode
	// (VectorMode.isRemoved): an earlier version built it and nothing here can
	// read it. Its collection opens; the index is neither searched ($knn on its
	// field is ErrVectorIndexUnsupported) nor maintained by writes, Stats report
	// it, and DropIndex is the only way out.
	unsupported bool
	// ix is the btree-resident HNSW graph for btree/hybrid modes; it is nil for
	// brute-force mode (search scans the documents) and for IVF mode (which uses
	// ivf instead).
	ix *vindex.Index
	// ivf is the btree-resident IVF-SQ index for VectorModeIVFSQ; nil otherwise.
	ivf *vivf.StoreIndex

	// collName and catalogKey are the identity of the generation this handle
	// was built from, captured at construction (bindIdentity) and immutable:
	// the loader carries a handle over to another version only under the
	// same collection name (loadVectorIndexFor).
	collName   string
	catalogKey []byte
}

// isIVF reports whether this index uses the IVF backend.
func (vi *vectorIndex) isIVF() bool { return vi.mode.isIVF() }

func vectorIndexNsPrefix(collName, indexName string) string {
	return "vix:" + collName + ":" + indexName
}

// vectorIndexNsSuffixes is the union of namespace suffixes across the vector
// backends: HNSW uses :adj and :vec, IVF uses :cb and :cell plus an empty :vec
// (the removed IVF-PQ layout's re-rank store, kept so earlier releases open
// the index). Shared by the drop and rename sweeps so the lists can't drift.
var vectorIndexNsSuffixes = []string{":meta", ":vec", ":adj", ":doc", ":lbl", ":cb", ":cell"}

// dropVectorIndexNamespaces deletes all btree namespaces backing a vector index.
// It drops the union of HNSW and IVF suffixes so it works for either backend,
// the quarantined one included; absent namespaces are ignored.
func dropVectorIndexNamespaces(tx *btree.WriteTx, collName, indexName string) error {
	prefix := vectorIndexNsPrefix(collName, indexName)
	for _, suf := range vectorIndexNsSuffixes {
		if err := tx.DeleteNamespace(prefix + suf); err != nil && !errors.Is(err, btree.ErrNamespaceNotFound) {
			return err
		}
	}
	return nil
}

// validateVectorParams refuses a definition no vector index is built or
// opened with: no Vector params, no Field, a Dim not above 0 or an unknown
// Mode, wrapped in ErrInvalidConfig; a Dot metric in the IVF mode
// (ErrVectorMetricUnsupported); and the removed IVF-PQ mode
// (ErrVectorIndexUnsupported). It runs when an index is created and when one
// is opened; validateVectorTuning adds the bounds a new index is held to.
func validateVectorParams(p *VectorParams) error {
	if p == nil {
		return fmt.Errorf("%w: a vector index requires Vector params", ErrInvalidConfig)
	}
	if p.Field == "" {
		return fmt.Errorf("%w: a vector index requires VectorParams.Field", ErrInvalidConfig)
	}
	if p.Dim <= 0 {
		return fmt.Errorf("%w: VectorParams.Dim is %d, not above 0", ErrInvalidConfig, p.Dim)
	}
	switch p.Mode {
	case VectorModeBTree, VectorModeHybrid, VectorModeBruteForce:
	case VectorModeIVFSQ:
		if p.Metric == VectorDot {
			// vivf has no dot-product ranking path: its distance surface is
			// L2, or cosine via unit-normalization (StoreParams.Normalize).
			// Accepting Dot here would silently rank by L2 — no error,
			// plausible neighbours, wrong order. Refuse until a real MIPS
			// path exists (dot-aware coarse assignment and scoring).
			return ErrVectorMetricUnsupported
		}
	case vectorModeIVFPQ:
		return fmt.Errorf("%w: mode %s; create the index in another mode", ErrVectorIndexUnsupported, p.Mode)
	default:
		return fmt.Errorf("%w: VectorParams.Mode %d is not one of the VectorMode constants", ErrInvalidConfig, p.Mode)
	}
	return nil
}

// Bounds of the VectorParams tuning fields, checked when an index is created
// (validateVectorTuning).
const (
	// maxVectorM is the largest HNSW M: layer 0 keeps up to 2·M neighbours per
	// node, and the adjacency record stores each layer's neighbour count in
	// two bytes (vindex encodeAdj).
	maxVectorM = (1<<16 - 1) / 2
	// maxVectorEf is the largest EfConstruction and EfSearch, the bound a
	// query's own $ef has (query.KnnMaxEf).
	maxVectorEf = query.KnnMaxEf
	// maxVectorClosure is the largest IVF Closure: a vector's :doc record
	// stores the number of cells it was placed in in one byte (vivf
	// maxDocCells, which an index an earlier release made with a larger
	// one is held to).
	maxVectorClosure = 1<<8 - 1
	// maxVectorUint32 is the largest Dim, NList and NProbe: the index's meta
	// record stores each in four bytes (vindex and vivf encodeMeta), so a
	// larger one would come back from it wrapped once the index is reopened.
	maxVectorUint32 = math.MaxUint32
)

// validateVectorTuning refuses, wrapped in ErrInvalidConfig, a value of p
// that an index cannot be built or stored with: a Metric or Quantization
// that is none of its constants (the HNSW modes would rank an unknown metric
// by cosine and the IVF mode by L2), a negative tuning value (zero picks the
// default), an M, EfConstruction, EfSearch or Closure past its bound, a Dim,
// NList or NProbe its meta record cannot hold, or a NaN CompactRatio, which
// no ratio reaches. It runs when an index is created, not when one an
// earlier release created is opened, ensured or copied (createVectorIndex).
func validateVectorTuning(p *VectorParams) error {
	switch p.Metric {
	case VectorCosine, VectorL2, VectorDot:
	default:
		return fmt.Errorf("%w: VectorParams.Metric %d is not one of the VectorMetric constants", ErrInvalidConfig, p.Metric)
	}
	switch p.Quantization {
	case VectorQuantNone, VectorQuantInt8:
	default:
		return fmt.Errorf("%w: VectorParams.Quantization %d is not one of the VectorQuantization constants", ErrInvalidConfig, p.Quantization)
	}
	for _, f := range [...]struct {
		name   string
		v, max int64
	}{
		{"Dim", int64(p.Dim), maxVectorUint32},
		{"M", int64(p.M), maxVectorM},
		{"EfConstruction", int64(p.EfConstruction), maxVectorEf},
		{"EfSearch", int64(p.EfSearch), maxVectorEf},
		{"NList", int64(p.NList), maxVectorUint32},
		{"NProbe", int64(p.NProbe), maxVectorUint32},
		{"Closure", int64(p.Closure), maxVectorClosure},
	} {
		if f.v < 0 {
			return fmt.Errorf("%w: VectorParams.%s is %d, a negative value", ErrInvalidConfig, f.name, f.v)
		}
		if f.v > f.max {
			return fmt.Errorf("%w: VectorParams.%s is %d, more than %d", ErrInvalidConfig, f.name, f.v, f.max)
		}
	}
	if math.IsNaN(p.CompactRatio) {
		return fmt.Errorf("%w: VectorParams.CompactRatio is NaN", ErrInvalidConfig)
	}
	return nil
}

// ErrVectorMetricUnsupported is returned when an index declares a metric the
// selected mode cannot rank by. Validation runs on both create and open, so a
// persisted index with an unsupported combination fails loudly instead of
// silently ranking by the wrong metric.
var ErrVectorMetricUnsupported = errors.New("any-store: vector index: VectorDot is not supported by the IVF mode; use VectorModeBTree, VectorModeHybrid or VectorModeBruteForce, or the Cosine/L2 metrics")

// ErrVectorIndexUnsupported names a vector index mode this version no longer
// supports. Creating an index in it is refused. For an index the catalog
// already describes in it (an earlier version built it; no backend here can
// read it) the collection still opens and the index is quarantined: $knn on
// its field and CompactVectorIndex return this error, writes leave it
// untouched, VectorIndexStats.Unsupported reports it, EnsureIndex of the name
// in another mode wraps it into ErrIndexMismatch — until DropIndex removes
// it, after which the name can be created again in a supported mode. Drop it
// before an earlier release opens the file: that release would serve the
// index, which this one's writes no longer maintain.
var ErrVectorIndexUnsupported = errors.New("any-store: vector index: mode no longer supported")

// ivfNList resolves the coarse cell count: explicit NList, else ~4·√N clamped to
// [16, 65536] (FAISS sizing), with a points-per-centroid floor so tiny collections
// don't over-partition.
func ivfNList(p *VectorParams, n int) int {
	if p.NList > 0 {
		return p.NList
	}
	nl := min(max(4*int(math.Sqrt(float64(n))), 16), 65536)
	if minCells := n / 39; minCells >= 1 && nl > minCells {
		nl = minCells // keep ≥~39 training points per centroid (FAISS floor)
	}
	if n > 0 && nl > n {
		nl = n // can't have more cells than points
	}
	return max(nl, 1)
}

// ivfStoreParams builds the vivf build/open parameters from VectorParams.
func ivfStoreParams(p *VectorParams, n int) vivf.StoreParams {
	closure := max(p.Closure, 1)
	nprobe := p.NProbe
	if nprobe < 1 {
		nprobe = 16
	}
	return vivf.StoreParams{
		Dim:       p.Dim,
		NList:     ivfNList(p, n),
		Assign:    closure,
		NProbe:    nprobe,
		Normalize: p.Metric == VectorCosine,
		KMeansPP:  true,
	}
}

func newVectorIndexFromVindex(c *collection, info IndexInfo, ix *vindex.Index) *vectorIndex {
	return &vectorIndex{
		c:            c,
		info:         info,
		fieldPath:    strings.Split(info.Vector.Field, "."),
		dim:          info.Vector.Dim,
		mode:         info.Vector.Mode,
		compactRatio: info.Vector.CompactRatio,
		ix:           ix,
	}
}

func newVectorIndexFromIVF(c *collection, info IndexInfo, ivf *vivf.StoreIndex) *vectorIndex {
	return &vectorIndex{
		c:            c,
		info:         info,
		fieldPath:    strings.Split(info.Vector.Field, "."),
		dim:          info.Vector.Dim,
		mode:         info.Vector.Mode,
		compactRatio: info.Vector.CompactRatio, // IVF: drift threshold for auto-rebuild
		ivf:          ivf,
	}
}

// extractVector reads the embedding from a document, returning ok=false when the
// field is absent or not a numeric array (the document is simply not indexed).
func (vi *vectorIndex) extractVector(it item, buf []float32) ([]float32, bool) {
	v := it.Value().Get(vi.fieldPath...)
	if v == nil {
		return nil, false
	}
	// Packed vector type: zero-copy []float32 view, copied into buf (the parser
	// buffer it points into is reused after this call).
	if v.Type() == anyenc.TypeVectorF32 {
		vec, err := v.VectorF32()
		if err != nil || len(vec) != vi.dim {
			return nil, false
		}
		return append(buf[:0], vec...), true
	}
	if v.Type() != anyenc.TypeArray {
		return nil, false
	}
	arr, err := v.Array()
	if err != nil || len(arr) != vi.dim {
		return nil, false
	}
	buf = buf[:0]
	for _, e := range arr {
		if e.Type() != anyenc.TypeNumber {
			return nil, false
		}
		buf = append(buf, float32(e.GetFloat64()))
	}
	return buf, true
}

// insert indexes the document's vector (no-op if the field is absent/invalid).
// Brute-force mode keeps no index, so there is nothing to maintain.
func (vi *vectorIndex) insert(tx *btree.WriteTx, it item, vbuf []float32) error {
	if vi.isIVF() {
		if vi.ivf == nil {
			return nil
		}
		vec, ok := vi.extractVector(it, vbuf)
		if !ok {
			return nil
		}
		return vi.ivf.Insert(tx, vi.c.appendId(nil, it.Value()), vec)
	}
	if vi.ix == nil {
		return nil
	}
	vec, ok := vi.extractVector(it, vbuf)
	if !ok {
		return nil
	}
	return vi.ix.Insert(tx, vi.c.appendId(nil, it.Value()), vec)
}

// delete removes the document's vector (no-op if it was never indexed).
func (vi *vectorIndex) delete(tx *btree.WriteTx, it item) error {
	if vi.isIVF() {
		if vi.ivf == nil {
			return nil
		}
		_, err := vi.ivf.Delete(tx, vi.c.appendId(nil, it.Value()))
		return err
	}
	if vi.ix == nil {
		return nil
	}
	_, err := vi.ix.Delete(tx, vi.c.appendId(nil, it.Value()))
	return err
}

// update reindexes only when the embedding changed: skip if equal, delete if the
// field went away, otherwise insert (which replaces the old node). This avoids
// re-inserting into the HNSW graph on every unrelated document update.
func (vi *vectorIndex) update(tx *btree.WriteTx, prevIt, it item) error {
	if vi.ix == nil && vi.ivf == nil {
		return nil
	}
	// Fast path: identical stored field → embedding unchanged, nothing to reindex.
	// anyencutil.Equal is a single bytes.Equal memcmp for the packed vector type and
	// alloc-free for arrays, so the common "document updated, embedding untouched"
	// case avoids both vector extractions below.
	newField := it.Value().Get(vi.fieldPath...)
	oldField := prevIt.Value().Get(vi.fieldPath...)
	if newField != nil && oldField != nil && anyencutil.Equal(newField, oldField) {
		return nil
	}
	newVec, newOk := vi.extractVector(it, nil)
	_, oldOk := vi.extractVector(prevIt, nil)
	if vi.isIVF() {
		switch {
		case newOk:
			return vi.ivf.Insert(tx, vi.c.appendId(nil, it.Value()), newVec) // Insert replaces
		case oldOk:
			_, err := vi.ivf.Delete(tx, vi.c.appendId(nil, it.Value()))
			return err
		}
		return nil
	}
	switch {
	case newOk:
		return vi.ix.Insert(tx, vi.c.appendId(nil, it.Value()), newVec)
	case oldOk:
		_, err := vi.ix.Delete(tx, vi.c.appendId(nil, it.Value()))
		return err
	}
	return nil
}

func (vi *vectorIndex) Info() IndexInfo { return vi.info }

// boundIn reports that the view of tx has the index of the collection
// collName at every root page this object was opened against — all of its
// namespaces, as the full-text loader checks (sameRoots): a drop and a
// recreate hand the freed pages out again, the :meta root alone can come
// back while the others moved. Brute-force indexes have no namespaces and
// are bound in any view that lists them.
func (vi *vectorIndex) boundIn(tx *btree.ReadTx, collName string) bool {
	if vi.ix == nil && vi.ivf == nil {
		return true
	}
	prefix := vectorIndexNsPrefix(collName, vi.info.Name)
	var (
		roots map[string]uint32
		build uint64
	)
	if vi.isIVF() {
		roots, build = vi.ivf.Roots(), vi.ivf.Build()
	} else {
		roots, build = vi.ix.Roots(), vi.ix.Build()
	}
	var meta *btree.Namespace
	for suffix, root := range roots {
		ns, err := tx.GetNamespace(prefix + suffix)
		if err != nil || ns.RootPage() != root {
			return false
		}
		if suffix == ":meta" {
			meta = ns
		}
	}
	// The build the view's meta names: a rebuild can put every namespace
	// back on its pages, and the object's RAM state — the hybrid tier, the
	// codebooks — belongs to the build it was opened for.
	var (
		viewBuild uint64
		err       error
	)
	if vi.isIVF() {
		viewBuild, err = vivf.BuildOf(tx, meta)
	} else {
		viewBuild, err = vindex.BuildOf(tx, meta)
	}
	return err == nil && viewBuild == build
}

// compact rebuilds the HNSW graph from its live vectors, reclaiming tombstones
// and superseded vectors, and returns a fresh *vectorIndex bound to the rebuilt
// namespaces (re-applying the mode's hybrid/vector-cache settings). Brute-force
// has no graph, so it is returned unchanged.
func (vi *vectorIndex) compact(tx *btree.WriteTx, collName string) (*vectorIndex, error) {
	if vi.isIVF() {
		// IVF has no tombstones to reclaim (deletes are physical); "compaction"
		// here means re-training the centroids from the live set to clear centroid
		// drift (RESEARCH_IVFPQ_BTREE.md §6). Recreates the namespaces, so the caller
		// MarkSchemaChanged (done by CompactVectorIndex) so peers reopen.
		ivf, err := vivf.Rebuild(tx, vectorIndexNsPrefix(collName, vi.info.Name))
		if err != nil {
			return nil, err
		}
		return newVectorIndexFromIVF(vi.c, vi.info, ivf), nil
	}
	if vi.ix == nil {
		return vi, nil
	}
	prefix := vectorIndexNsPrefix(collName, vi.info.Name)
	ix, err := vindex.Compact(tx, prefix, vectorIndexSeed(collName, vi.info.Name))
	if err != nil {
		return nil, err
	}
	hybrid := vi.info.Vector.Mode == VectorModeHybrid
	ix.SetHybrid(hybrid)
	ix.SetVectorCache(hybrid && vi.info.Vector.HybridCacheVectors)
	return newVectorIndexFromVindex(vi.c, vi.info, ix), nil
}

// overThreshold reports whether tombstones have reached compactRatio × live
// nodes (so an auto-compaction is due). Cheap: one meta read, no namespace walk.
func (vi *vectorIndex) overThreshold(tx *btree.ReadTx) (bool, error) {
	if vi.isIVF() {
		if vi.ivf == nil || vi.compactRatio <= 0 {
			return false, nil
		}
		score, err := vi.ivf.DriftScore(tx)
		if err != nil {
			return false, err
		}
		return score >= vi.compactRatio, nil
	}
	if vi.ix == nil || vi.compactRatio <= 0 {
		return false, nil
	}
	live, deleted, _, err := vi.ix.Counts(tx)
	if err != nil {
		return false, err
	}
	return deleted > 0 && float64(deleted) >= vi.compactRatio*float64(live), nil
}

// unsupportedSizes fills the size fields of a quarantined index's stats from
// its namespaces by suffix (the removed IVF-PQ layout: :vec re-rank store,
// :cell codes + :cb codebooks, :doc+:lbl, :meta), without decoding anything;
// absent namespaces count as empty.
func (vi *vectorIndex) unsupportedSizes(tx *btree.ReadTx, collName string, st *VectorIndexStats) error {
	prefix := vectorIndexNsPrefix(collName, vi.info.Name)
	pages := func(suffixes ...string) (int, error) {
		total := 0
		for _, suf := range suffixes {
			ns, err := tx.GetNamespace(prefix + suf)
			if err != nil {
				if errors.Is(err, btree.ErrNamespaceNotFound) {
					continue
				}
				return 0, err
			}
			sz, err := tx.NamespaceSize(ns)
			if err != nil {
				return 0, err
			}
			total += sz.TotalPages() * int(vi.c.db.btreeDB.PageSize())
		}
		return total, nil
	}
	var err error
	if st.VectorBytes, err = pages(":vec"); err != nil {
		return err
	}
	if st.GraphBytes, err = pages(":cell", ":cb", ":adj"); err != nil {
		return err
	}
	if st.MappingBytes, err = pages(":doc", ":lbl"); err != nil {
		return err
	}
	if st.MetaBytes, err = pages(":meta"); err != nil {
		return err
	}
	st.SizeBytes = st.VectorBytes + st.GraphBytes + st.MappingBytes + st.MetaBytes
	return nil
}

// bindIdentity stamps the immutable generation identity (see the field
// comments): every constructor funnel calls it before the handle is returned
// or published.
func (vi *vectorIndex) bindIdentity(collName string) {
	vi.collName = collName
	vi.catalogKey = indexKey(collName, vi.info.Name)
}

// loadVectorIndexAs opens the index from the given snapshot under collName —
// the collection's name AS THAT SNAPSHOT knows it, which may legitimately
// differ from the collection's present name (a later rename).
func (c *collection) loadVectorIndexAs(tx *btree.ReadTx, collName string, info IndexInfo) (*vectorIndex, error) {
	if info.Vector != nil && info.Vector.Mode.isRemoved() {
		// Quarantine, not a failed open: the collection stays usable and the
		// app can DropIndex (the only operation the index still takes).
		vi := newVectorIndexFromVindex(c, info, nil)
		vi.unsupported = true
		vi.bindIdentity(collName)
		return vi, nil
	}
	if err := validateVectorParams(info.Vector); err != nil {
		return nil, err
	}
	vi, err := func() (*vectorIndex, error) {
		if info.Vector.Mode.isBruteForce() {
			// No on-disk graph to open — the index is metadata only.
			return newVectorIndexFromVindex(c, info, nil), nil
		}
		prefix := vectorIndexNsPrefix(collName, info.Name)
		if info.Vector.Mode.isIVF() {
			ivf, e := vivf.OpenTx(tx, prefix)
			if e != nil {
				return nil, e
			}
			return newVectorIndexFromIVF(c, info, ivf), nil
		}
		ix, e := vindex.OpenTx(tx, prefix, vectorIndexSeed(collName, info.Name))
		if e != nil {
			return nil, e
		}
		hybrid := info.Vector.Mode == VectorModeHybrid
		ix.SetHybrid(hybrid)
		ix.SetVectorCache(hybrid && info.Vector.HybridCacheVectors)
		return newVectorIndexFromVindex(c, info, ix), nil
	}()
	if err != nil {
		return nil, err
	}
	vi.bindIdentity(collName)
	return vi, nil
}

// createVectorIndex creates a new vector index (namespaces + meta) and builds it
// from the collection's existing documents, all within tx. copied creates the
// definition of an index a source database holds (CopyToLatestFormat), which
// the bounds of a new index do not apply to.
func (c *collection) createVectorIndex(tx *btree.WriteTx, s *collSchema, info IndexInfo, copied bool) (*vectorIndex, error) {
	if err := validateVectorParams(info.Vector); err != nil {
		return nil, err
	}
	tx.MarkSchemaChanged()
	if info.Name == "" {
		info.Name = info.Vector.Field
	}
	if err := validateIndexName(info.Name); err != nil {
		return nil, err
	}
	if err := c.db.registerIndex(tx, s.name, info); err != nil {
		return nil, err
	}
	// The tuning bounds apply to an index being created, so they are checked
	// once registerIndex has found no index of the name: an identical
	// definition an earlier release created past them (an EfSearch above
	// 65,536) is ErrIndexExists, which EnsureIndex keeps, as before. A
	// refusal here returns before anything is built, and the operation's
	// rollback takes the catalog record back out. A copy keeps the source's
	// definition, which an earlier release may have created past them, and
	// refuses only an HNSW M the graph cannot be built with: the build sizes
	// a node's neighbour lists by M (2·M on layer 0, 0 picking the default),
	// and a negative M, which an earlier release took on an empty collection,
	// would size them below zero.
	if !copied {
		if err := validateVectorTuning(info.Vector); err != nil {
			return nil, err
		}
	} else if !info.Vector.Mode.isBruteForce() && !info.Vector.Mode.isIVF() && info.Vector.M < 0 {
		return nil, fmt.Errorf("%w: VectorParams.M is %d, a negative value: an HNSW graph cannot be built with it", ErrInvalidConfig, info.Vector.M)
	}
	if info.Vector.Mode.isBruteForce() {
		// Brute-force: no namespaces, no graph, nothing to build from documents.
		// The persisted metadata above is the entire index.
		return newVectorIndexFromVindex(c, info, nil), nil
	}
	prefix := vectorIndexNsPrefix(s.name, info.Name)

	// Collect (id, vector) from existing documents, then build the index in RAM
	// and flush it in one bulk pass (vindex.BulkBuild) — far faster than inserting
	// node-by-node through the btree (no per-edge copy-on-write churn). The bulk path
	// produces a graph byte-identical to the per-insert path, so it is a pure speedup.
	// NOTE: this holds every indexed vector in RAM during the build; for very large
	// collections a maintenance_work_mem-style cap + fallback to per-insert is future
	// work (see BUILD_SPEED.md).
	tmpVI := newVectorIndexFromVindex(c, info, nil) // extractVector needs fieldPath/dim
	var ids [][]byte
	var vecs [][]float32
	cursor := tx.NewCursor(s.ns)
	defer cursor.Close()
	if err := cursor.First(); err != nil {
		return nil, err
	}
	p2 := &anyenc.Parser{}
	for cursor.Valid() {
		val, verr := cursor.Value()
		if verr != nil {
			return nil, verr
		}
		doc, perr := p2.Parse(val) // compression-aware
		if perr != nil {
			return nil, perr
		}
		it := item{val: doc}
		if vec, ok := tmpVI.extractVector(it, nil); ok { // nil buf → fresh copy per doc
			ids = append(ids, c.appendId(nil, it.Value()))
			vecs = append(vecs, vec)
		}
		if err := cursor.Next(); err != nil {
			return nil, err
		}
	}

	// IVF: train the coarse centroids and write the inverted lists in one pass
	// (RESEARCH_IVFPQ_BTREE.md §5.1). nlist/closure auto-size from the live count.
	// IVF trains from the existing documents, so the index must be created on a
	// populated collection (the documented bulk-load pattern); creating it empty
	// has no data to learn the centroids from.
	if info.Vector.Mode.isIVF() {
		if info.Vector.NList > len(vecs) && !copied {
			// k-means cannot make more cells than it has vectors to train on,
			// and sizes its centroid table by NList: FAISS refuses the same
			// ("Number of training points should be at least as large as
			// number of clusters"). Checked before the empty case below, so
			// an explicit NList on a collection with no usable vector is
			// this error too.
			return nil, fmt.Errorf("%w: VectorParams.NList is %d, more than the %d vectors to train on", ErrInvalidConfig, info.Vector.NList, len(vecs))
		}
		if len(vecs) == 0 {
			return nil, fmt.Errorf("vector index: IVF requires existing documents to train — insert documents before creating the index")
		}
		// A copied index whose collection has fewer vectors than its NList
		// (some were deleted since it was built) trains one cell per
		// vector, as a rebuild of the source would (vivf ivfRebuildNList).
		// A copied Closure above 255 places a vector in at most 255 cells,
		// as every build, insert and rebuild of vivf does (maxDocCells).
		// The index's meta record keeps the 255 it was built with, and its
		// catalog record the source's NList and Closure.
		sp := ivfStoreParams(info.Vector, len(vecs))
		sp.NList = min(sp.NList, len(vecs))
		ivf, err := vivf.BulkBuild(tx, prefix, sp, ids, vecs)
		if err != nil {
			return nil, err
		}
		return newVectorIndexFromIVF(c, info, ivf), nil
	}

	p := vindex.Params{
		Dim:            info.Vector.Dim,
		Metric:         info.Vector.Metric.toVindex(),
		M:              info.Vector.M,
		EfConstruction: info.Vector.EfConstruction,
		EfSearch:       info.Vector.EfSearch,
		Quantization:   info.Vector.Quantization.toVindex(),
	}
	// Parallel in-RAM build (graph constructed concurrently in RAM, then flushed
	// single-threaded) — ~17x faster than per-insert at scale. threads=0 → GOMAXPROCS.
	// The parallel phase touches only RAM; tx is used single-threaded in the flush.
	ix, err := vindex.BulkBuildParallel(tx, prefix, p, vectorIndexSeed(s.name, info.Name), ids, vecs, 0)
	if err != nil {
		return nil, err
	}
	hybrid := info.Vector.Mode == VectorModeHybrid
	ix.SetHybrid(hybrid)
	ix.SetVectorCache(hybrid && info.Vector.HybridCacheVectors)
	return newVectorIndexFromVindex(c, info, ix), nil
}

// ErrMultipleVectorClauses is returned when a query carries more than one $knn
// clause (unsupported).
var ErrMultipleVectorClauses = errors.New("any-store: query has multiple vector clauses")

// ErrInvalidVectorQuery is returned when a $knn clause is malformed: an empty or
// non-finite $query, a $query whose length differs from the index dimension, or
// an out-of-range $k/$ef. It says nothing about non-$knn clauses on a
// vector-indexed field — those are ordinary filters on every verb.
var ErrInvalidVectorQuery = errors.New("any-store: invalid $knn clause")

// ErrNoVectorIndex is returned when a $knn clause targets a field with no vector
// index (or $index names one that doesn't exist). Exact search is an index MODE
// (VectorModeBruteForce), not a fallback.
var ErrNoVectorIndex = errors.New("any-store: no vector index on field")

// ErrAmbiguousVectorIndex is returned when a $knn clause targets a field with
// more than one vector index and no $index to disambiguate. Without it the
// searched index — and therefore the selected documents, on Delete too — would
// depend on index load order.
var ErrAmbiguousVectorIndex = errors.New("any-store: field has multiple vector indexes; name one with $index")

// ErrKnnBadPlacement is returned when a $knn clause sits anywhere other than the
// top level or under $and: a ranked source cannot be a disjunct ($or/$nor), a
// negation ($not — fail-closed Ok would reflect to match-all), or a nested
// sub-filter.
var ErrKnnBadPlacement = errors.New("any-store: $knn is only allowed at the top level or under $and")

// ErrKnnWithText is returned when one query carries both $knn and $text: a query
// has one source.
var ErrKnnWithText = errors.New("any-store: $knn and $text cannot be combined in one query")

// ErrLegacyVectorClause is returned, on every verb, for the pre-$knn ANN
// spelling — a bare equality of a dim-sized numeric array against a
// vector-indexed field. Silent demotion to a literal filter would mean 0 rows
// (packed storage) or 1 row (plain-array storage) with err == nil; a hard error
// turns every migration point into a test failure instead.
var ErrLegacyVectorClause = errors.New(`any-store: field has a vector index; a bare-array equality clause is no longer an ANN query — use {"$knn":{"$query":[...],"$k":N}} (or query.NewKnn) to search it`)

// ErrDistanceWithoutVector is returned when the synthetic _distance field is used
// in a filter or sort but the query has no $knn clause to produce it.
var ErrDistanceWithoutVector = errors.New("any-store: _distance is only available in a vector query")

// detectKnnQuery is a SYNTACTIC operator check (template: detectFtsQuery): it
// finds the $knn clause, validates it, resolves the vector index, and returns
// the planner spec plus the residual filter (the original tree minus the Knn
// node). Returns (nil, original, nil) when the query has no $knn.
//
// It runs on EVERY verb, via compilePlan, and it is AUTHORITATIVE: every rule
// parseKnn enforces is re-checked here, because ParseCondition short-circuits
// on an already-built Filter and the production consumers build their ANN
// filter programmatically — this walk is the only validation they ever see.
// NOTE: the result is deliberately NOT memoized across calls. The spec's
// Search closure captures the resolved *vectorIndex HANDLE, and which handle
// that is depends on the transaction — a spec detected before the verb's tx
// opens (a read verb's validateSources runs pre-tx, ahead of the
// unsatisfiable() short-circuit) would search a peer-rebuilt index through
// its dead gen-0 namespaces (caught by the multiprocess IVF consistency
// test). compilePlan re-detects after the tx begins, on the version resolved
// for it.
func (q *collQuery) detectKnnQuery(s *collSchema) (*qplanner.VectorQuerySpec, query.Filter, error) {
	if q.cond == nil || !query.ContainsKnn(q.cond) {
		return nil, q.cond, nil
	}
	node, err := findKnnClause(q.cond)
	if err != nil {
		return nil, nil, err
	}
	knn, _ := knnOf(node.Filter)
	// Re-check the parse-time argument rules (query.Knn.Validate is the one
	// shared copy): programmatic NewKnn filters never see the parser, and this
	// walk is the only validation they get. Wrapped in ErrInvalidVectorQuery
	// so consumers have a matchable sentinel.
	if verr := knn.Validate(); verr != nil {
		return nil, nil, fmt.Errorf("%w: %s", ErrInvalidVectorQuery, verr)
	}
	field := strings.Join(node.Path, ".")
	vi, err := resolveKnnIndex(s.vindexes, field, knn.Index)
	if err != nil {
		return nil, nil, err
	}
	if vi.unsupported {
		// Never fall through to the brute-force branch below: a quarantined
		// index must fail loudly, not silently scan the collection.
		return nil, nil, fmt.Errorf("%w: index %q (mode %s) on %q; drop the index and recreate it in another mode", ErrVectorIndexUnsupported, vi.info.Name, vi.mode, field)
	}
	if len(knn.Query) != vi.dim {
		return nil, nil, fmt.Errorf("%w: $knn on %q: got %d dims, index has %d", ErrInvalidVectorQuery, field, len(knn.Query), vi.dim)
	}

	residual := knnResidualFilter(q.cond)
	// HARD post-condition, not an optimization: a Knn leaking into the residual
	// filter fail-closes every candidate — Iter = 0 rows, Delete = no-op,
	// err == nil, on all verbs. findKnnClause has already rejected every shape
	// the strip cannot handle, so this is unreachable; keep it that way.
	if query.ContainsKnn(residual) {
		return nil, nil, fmt.Errorf("%w: internal: $knn survived residual extraction", ErrKnnBadPlacement)
	}
	hasResidual := residual != nil && !isAllQueryFilter(residual)

	captured := vi
	spec := &qplanner.VectorQuerySpec{
		Query:          knn.Query,
		K:              knn.K,
		IndexName:      vi.info.Name,
		TotallyOrdered: true, // all three backends return (distance, docId) ascending
		// Probe (exact pre-filter) form: score a candidate's stored vector
		// directly from the parsed document — the same vector source and
		// distance kernel as the brute-force backend, so exact-mode distances
		// are bit-identical to brute-driver distances.
		DistFromDoc: knnDistFromDoc(vi, knn.Query),
	}
	switch {
	case vi.isIVF():
		// IVF: probe a few cells (contiguous range scans), re-rank by exact
		// distance. ef is the candidate count kept from the scan; nprobe is fixed
		// in the index.
		// The default depth is 8 per probed cell. NProbe is bounded first:
		// knnEf caps the default at vectorEfCap anyway, and a large NProbe
		// (up to 2^32-1 is stored) times 8 overflows a 32-bit int.
		spec.Ef = knnEf(knn.Ef, min(captured.ivf.NProbe(), vectorEfCap)*8, knn.K, hasResidual)
		spec.MaxEf = knnMaxEf(knn.Ef, spec.Ef, knn.K)
		// ~2.2 cost units per ef candidate measured on the vector_restrict
		// benchmark (cell scans, amortized).
		spec.SearchCostPerCand = 2.5
		spec.Count = captured.ivf.Count
		// The NProbe nearest cells hold vectors far from the query, and other
		// cells nearer ones: a filter on the distance takes a wide search. In one
		// of the caller's own type only its bounds tell, which VectorIter ends the
		// search on as well.
		byDistance := filterRefsField(residual, qplanner.DistanceField)
		if hasResidual && !byDistance {
			bounds, _ := query.TightIndexBounds(residual, qplanner.DistanceField)
			byDistance = len(bounds) > 0
		}
		spec.Search = func(tx *btree.ReadTx, qv []float32, ef int, wide bool) ([]qplanner.VectorCandidate, bool, error) {
			atLeast := 0
			if wide || byDistance {
				atLeast = ef * vectorWideScan
			}
			cands, more, err := captured.ivf.SearchWide(tx, qv, ef, atLeast)
			if err != nil {
				return nil, false, err
			}
			out := make([]qplanner.VectorCandidate, len(cands))
			for i, c := range cands {
				out[i] = qplanner.VectorCandidate{DocId: c.DocID, Distance: c.Distance}
			}
			return out, more, nil
		}
	case vi.ix == nil:
		// Brute-force: the scan computes an exact distance for every document,
		// so it can rank and cut to k itself — but ONLY when no residual will
		// discard candidates downstream (it is the one backend that can
		// guarantee k post-residual survivors, by returning everything).
		spec.BruteDriver = true
		topK := 0
		if !hasResidual {
			topK = knn.K
		}
		spec.Search = func(tx *btree.ReadTx, qv []float32, _ int, _ bool) ([]qplanner.VectorCandidate, bool, error) {
			cands, err := q.c.bruteVectorCandidates(tx, s.ns, captured, qv, topK)
			return cands, false, err
		}
	default:
		// HNSW: ef is the beam width. Graph traversal touches ~M neighbours
		// per accepted candidate, so it prices above IVF's linear cell scans.
		spec.SearchCostPerCand = 4.0
		spec.Count = func(tx *btree.ReadTx) (int, error) {
			_, _, total, err := captured.ix.Counts(tx)
			return total, err
		}
		spec.Ef = knnEf(knn.Ef, vi.ix.EfSearch(), knn.K, hasResidual)
		spec.MaxEf = knnMaxEf(knn.Ef, spec.Ef, knn.K)
		spec.Search = func(tx *btree.ReadTx, qv []float32, ef int, _ bool) ([]qplanner.VectorCandidate, bool, error) {
			cands, err := captured.ix.SearchCandidates(tx, qv, ef)
			if err != nil {
				return nil, false, err
			}
			out := make([]qplanner.VectorCandidate, len(cands))
			for i, c := range cands {
				out[i] = qplanner.VectorCandidate{DocId: c.DocID, Distance: c.Distance}
			}
			// A beam short of ef ran out of nodes to visit.
			return out, len(out) >= ef, nil
		}
	}
	return spec, residual, nil
}

// knnOf extracts the Knn from a leaf, accepting the pointer form too: every
// composite filter here has value-receiver methods, so a hand-built &Knn{…}
// satisfies query.Filter just like Knn does, and a value-only type test would
// let it slip past detection into the residual (fail-closed → 0 rows / no-op
// writes with err == nil).
func knnOf(f query.Filter) (query.Knn, bool) {
	switch k := f.(type) {
	case query.Knn:
		return k, true
	case *query.Knn:
		return *k, true
	}
	return query.Knn{}, false
}

// findKnnClause walks the WHOLE tree for the single legal $knn placement:
// Key{path, Knn} at the top level or under $and (any nesting; And/*And). Every
// composite is matched in BOTH value and pointer form — a pointer-built
// &Not{Key{v, Knn}} that a value-only switch skipped would evaluate
// !false == match-all on Delete. A second hit is ErrMultipleVectorClauses; a
// Knn under Or/Nor/Not, nested inside a Key's inner filter, or bare (no Key
// naming the field) is ErrKnnBadPlacement. Callers guarantee ContainsKnn(f).
func findKnnClause(f query.Filter) (node query.Key, err error) {
	var found bool
	var walkKey func(ft query.Key)
	var walk func(f query.Filter)
	walkKey = func(ft query.Key) {
		if _, isKnn := knnOf(ft.Filter); isKnn {
			if found {
				err = ErrMultipleVectorClauses
				return
			}
			node, found = ft, true
			return
		}
		// A Knn deeper inside this Key's inner filter (Key{p, And{Knn,…}},
		// Key{p, Not{Knn}}, …) cannot be stripped as a unit.
		if query.ContainsKnn(ft.Filter) {
			err = ErrKnnBadPlacement
		}
	}
	walk = func(f query.Filter) {
		if err != nil {
			return
		}
		switch ft := f.(type) {
		case query.Knn, *query.Knn:
			// A bare Knn names no field: nothing to resolve an index against.
			err = fmt.Errorf("%w (a $knn must name its field: query.Key{Path, Knn})", ErrKnnBadPlacement)
		case query.Key:
			walkKey(ft)
		case *query.Key:
			walkKey(*ft)
		case query.And:
			for _, sub := range ft {
				walk(sub)
			}
		case *query.And:
			for _, sub := range *ft {
				walk(sub)
			}
		default:
			// Or/Nor/Not (any form), or an unknown filter type wrapping a Knn:
			// not a placement the residual builder can strip.
			if query.ContainsKnn(f) {
				err = ErrKnnBadPlacement
			}
		}
	}
	walk(f)
	if err != nil {
		return query.Key{}, err
	}
	if !found {
		return query.Key{}, fmt.Errorf("%w: internal: ContainsKnn true but no clause found", ErrKnnBadPlacement)
	}
	return node, nil
}

// knnResidualFilter returns f minus the (unique — findKnnClause enforced it)
// Key{…, Knn} node, recursively rebuilding And/*And and collapsing an empty
// result to nil, NOT All{}: the ef sizing and the brute-force topK both key off
// "no residual", and an All{} would silently flip them to the ×10
// over-fetch / full-ranking path on every bare $knn.
//
// The strip tests the NODE (is this Key's inner filter the Knn?), never the
// path: And{Key{v, Knn}, Key{v, Comp{Ne,…}}} is legal programmatically, and a
// path-keyed strip would drop the $ne too — widening the residual, so Delete
// would remove documents the filter excluded. Pointer-built *Key/*Knn strip
// identically (findKnnClause accepted them, so the strip must too).
func knnResidualFilter(f query.Filter) query.Filter {
	switch ft := f.(type) {
	case query.Key:
		if _, isKnn := knnOf(ft.Filter); isKnn {
			return nil
		}
		return ft
	case *query.Key:
		if _, isKnn := knnOf(ft.Filter); isKnn {
			return nil
		}
		return ft
	case query.And:
		rest := make(query.And, 0, len(ft))
		for _, sub := range ft {
			if r := knnResidualFilter(sub); r != nil {
				rest = append(rest, r)
			}
		}
		switch len(rest) {
		case 0:
			return nil
		case 1:
			return rest[0]
		default:
			return rest
		}
	case *query.And:
		return knnResidualFilter(query.And(*ft))
	default:
		return f
	}
}

// isAllQueryFilter reports whether f is the match-all filter. Distinct from
// nil: knnResidualFilter never produces All{}, but a programmatic caller can
// hand us And{Key{v,Knn}, All{}}, and All must not count as "has residual".
func isAllQueryFilter(f query.Filter) bool {
	_, isAll := f.(query.All)
	return isAll
}

// resolveKnnIndex picks the vector index a $knn clause searches. With $index
// set, the name must exist and be a vector index on the field; without it, the
// field must carry exactly one vector index — with two, the searched index (and
// therefore the selected documents, on Delete too) would depend on load order.
func resolveKnnIndex(vidxs []*vectorIndex, field, indexName string) (*vectorIndex, error) {
	// An unsupported (quarantined) index is chosen only by name, or when it
	// is the field's only index — so its error surfaces — never over a
	// supported one: the replacement can be built under another name before
	// the old index is dropped, and unqualified $knn keeps working meanwhile.
	var match, unsupported *vectorIndex
	for _, v := range vidxs {
		if v.info.Vector.Field != field {
			continue
		}
		if indexName != "" {
			if v.info.Name == indexName {
				return v, nil
			}
			continue
		}
		if v.unsupported {
			unsupported = v
			continue
		}
		if match != nil {
			return nil, fmt.Errorf("%w: field %q", ErrAmbiguousVectorIndex, field)
		}
		match = v
	}
	if match == nil {
		match = unsupported
	}
	if match == nil {
		if indexName != "" {
			return nil, fmt.Errorf("%w: %q ($index %q matches no vector index on that field)", ErrNoVectorIndex, field, indexName)
		}
		return nil, fmt.Errorf("%w: %q", ErrNoVectorIndex, field)
	}
	return match, nil
}

// rejectLegacyVectorClause errors on the pre-$knn ANN spelling: an equality of
// a plain dim-sized numeric ARRAY against a vector-indexed field, anywhere in
// the tree (full walk — Or/Nor/Not/Key included, so no placement smuggles one
// past). Scoped to TypeArray only, NEVER TypeVectorF32: $eq against a packed
// {"$vector":[…]} literal is ordinary byte equality (Rule V defines it), and
// catching it would make exact-vector equality unexpressible. The == dim
// requirement means {"v":{"$eq":[]}} is never caught (validateVectorParams
// forbids dim == 0).
func rejectLegacyVectorClause(f query.Filter, vidxs []*vectorIndex) error {
	if f == nil || len(vidxs) == 0 {
		return nil
	}
	return rejectLegacyWalk(f, "", vidxs)
}

func rejectLegacyWalk(f query.Filter, path string, vidxs []*vectorIndex) error {
	each := func(fs []query.Filter) error {
		for _, sub := range fs {
			if err := rejectLegacyWalk(sub, path, vidxs); err != nil {
				return err
			}
		}
		return nil
	}
	switch ft := f.(type) {
	case query.And:
		return each(ft)
	case *query.And:
		return each(*ft)
	case query.Or:
		return each(ft)
	case *query.Or:
		return each(*ft)
	case query.Nor:
		return each(ft)
	case *query.Nor:
		return each(*ft)
	case query.Not:
		return rejectLegacyWalk(ft.Filter, path, vidxs)
	case *query.Not:
		return rejectLegacyWalk(ft.Filter, path, vidxs)
	case query.Key:
		return rejectLegacyKey(ft, path, vidxs)
	case *query.Key:
		return rejectLegacyKey(*ft, path, vidxs)
	case *query.Comp:
		// The legacy trigger is $eq — the old ANN spelling — AND $ne: on
		// packed storage a plain-array operand never byte-equals the stored
		// TypeVectorF32 value, so a dim-sized-array $ne is true for EVERY
		// document (a "delete all but this vector" that removes that vector
		// too, silently). Both are the same ANN-shaped-literal mistake.
		// (Deliberate widening of the design's Eq-only scoping — the design's
		// own rationale, "loud error over two silent wrong answers", applies
		// with more force to the match-all direction.)
		if path == "" || (ft.CompOp != query.CompOpEq && ft.CompOp != query.CompOpNe) {
			return nil
		}
		raw := ft.EqValue
		if len(raw) == 0 || raw[0] != byte(anyenc.TypeArray) {
			return nil
		}
		for _, vi := range vidxs {
			if vi.info.Vector.Field != path {
				continue
			}
			if vec, ok := anyenc.AppendFloat32s(raw, nil); ok && len(vec) == vi.dim {
				return fmt.Errorf("%w (field %q, index %q)", ErrLegacyVectorClause, path, vi.info.Name)
			}
		}
	}
	return nil
}

func rejectLegacyKey(ft query.Key, path string, vidxs []*vectorIndex) error {
	p := strings.Join(ft.Path, ".")
	if path != "" {
		p = path + "." + p
	}
	return rejectLegacyWalk(ft.Filter, p, vidxs)
}

// knnEf resolves the ANN candidate depth. PURE function of the clause (+
// whether a residual filter exists). q.limit / q.offset / q.sort are
// deliberately NOT inputs, so every verb computes the same ef and walks the
// same beam — that is what makes Count == len(Iter) a theorem instead of a
// hope. It is the depth of the first search: how much deeper one that comes up
// short of k goes (knnMaxEf) follows from the clause and the documents the
// snapshot holds, never from how much of the result the verb reads.
func knnEf(explicit, indexDefault, k int, hasResidual bool) int {
	ef := explicit
	if ef == 0 {
		ef = indexDefault
		want := k
		if hasResidual {
			want = k * vectorOverFetch
		}
		if ef < want {
			ef = want
		}
		if c := max(vectorEfCap, k); ef > c {
			ef = c // the cap may NEVER starve k
		}
	}
	if ef < k {
		ef = k
	}
	return ef
}

// knnMaxEf is the most candidates a $knn short of k documents considers
// (qplanner.VectorIter). An explicit $ef is the caller's budget: an HNSW search
// spends it at once, an IVF one can have read cells that hold fewer candidates,
// and goes on to $ef.
func knnMaxEf(explicit, ef, k int) int {
	if explicit > 0 {
		return ef
	}
	return max(ef, vectorWidenCap, k*vectorOverFetch)
}

// filterRefsField reports whether the filter tree references the given field
// path (used to detect _distance outside a vector query). FULL walk —
// And/Or/Nor/Not/Key, value and pointer forms — so no placement hides a
// reference. A nested Key's path is RELATIVE to its parent: the walk descends
// with the remaining suffix, so Key{["a"], Key{["_distance"], …}} refers to
// the stored field "a._distance", not the synthetic top-level "_distance".
func filterRefsField(f query.Filter, field string) bool {
	switch v := f.(type) {
	case query.And:
		return anyRefsField(v, field)
	case *query.And:
		return anyRefsField(*v, field)
	case query.Or:
		return anyRefsField(v, field)
	case *query.Or:
		return anyRefsField(*v, field)
	case query.Nor:
		return anyRefsField(v, field)
	case *query.Nor:
		return anyRefsField(*v, field)
	case query.Not:
		return filterRefsField(v.Filter, field)
	case *query.Not:
		return filterRefsField(v.Filter, field)
	case query.Key:
		return keyRefsField(v, field)
	case *query.Key:
		return keyRefsField(*v, field)
	}
	return false
}

func anyRefsField(fs []query.Filter, field string) bool {
	for _, c := range fs {
		if filterRefsField(c, field) {
			return true
		}
	}
	return false
}

func keyRefsField(v query.Key, field string) bool {
	p := strings.Join(v.Path, ".")
	if p == field {
		return true
	}
	// Nested Keys address sub-paths of this Key: only the matching suffix of
	// field can still be referenced below.
	if suffix, ok := strings.CutPrefix(field, p+"."); ok {
		return filterRefsField(v.Filter, suffix)
	}
	return false
}

// sortRefsField reports whether any sort key is the given field.
func sortRefsField(s query.Sort, field string) bool {
	if s == nil {
		return false
	}
	for _, sf := range s.Fields() {
		if sf.Field == field {
			return true
		}
	}
	return false
}

// bruteVectorCandidates scans the whole collection and returns the documents
// ranked by exact distance to qv (ascending, ties by docId) — the candidate
// source for a brute-force vector index. It uses the same distance kernel as
// the ANN index, so rankings are identical. topK > 0 bounds the result to the
// k closest documents via a max-heap (only valid when the whole set is not
// needed downstream); topK == 0 returns every document, still ranked.
//
// The scan never builds a document tree: the vector field's raw bytes are
// read with anyenc's lazy RawByPath into a reused buffer, and the docId is
// the cursor key itself (the data namespace is keyed by encoded id). All
// per-document state lives in reused buffers; the candidates' ids share one
// arena.
// knnDistFromDoc builds the probe-form distance closure: extract the field's
// vector from a PARSED document (both representations — the packed
// TypeVectorF32 blob and a plain numeric array, mirroring anyenc's
// AppendFloat32s) and score it with the index's metric kernel. ok=false when
// the field is absent, not a vector, or mis-dimensioned — exactly the
// documents the ANN backends never index. The closure owns a scratch buffer;
// a query executes single-threaded.
func knnDistFromDoc(vi *vectorIndex, qv []float32) func(doc *anyenc.Value) (float32, bool) {
	dist := vindex.DistanceFor(vi.info.Vector.Metric.toVindex())
	// Scratch for the numeric-array representation only, allocated lazily:
	// packed TypeVectorF32 storage (the normal case) reads zero-copy, and
	// detectKnnQuery builds one discarded spec per query (validateSources).
	var buf []float32
	return func(doc *anyenc.Value) (float32, bool) {
		v := doc.Get(vi.fieldPath...)
		if v == nil {
			return 0, false
		}
		switch v.Type() {
		case anyenc.TypeVectorF32:
			vec, err := v.VectorF32()
			if err != nil || len(vec) != vi.dim {
				return 0, false
			}
			return dist(qv, vec), true
		case anyenc.TypeArray:
			arr, err := v.Array()
			if err != nil || len(arr) != vi.dim {
				return 0, false
			}
			if buf == nil {
				buf = make([]float32, 0, vi.dim)
			}
			buf = buf[:0]
			for _, el := range arr {
				f, ferr := el.Float64()
				if ferr != nil {
					return 0, false
				}
				buf = append(buf, float32(f))
			}
			return dist(qv, buf), true
		}
		return 0, false
	}
}

func (c *collection) bruteVectorCandidates(tx *btree.ReadTx, dataNs *btree.Namespace, vi *vectorIndex, qv []float32, topK int) ([]qplanner.VectorCandidate, error) {
	dist := vindex.DistanceFor(vi.info.Vector.Metric.toVindex())
	cursor := tx.NewCursor(dataNs)
	defer cursor.Close()
	if err := cursor.First(); err != nil {
		return nil, err
	}
	type cand struct {
		d     float32
		idOff uint32
		idLen uint32
	}
	var (
		p      anyenc.Parser
		vbuf   = make([]float32, 0, vi.dim)
		valBuf []byte
		cands  []cand
		arena  []byte
	)
	idOf := func(cd cand) []byte { return arena[cd.idOff : cd.idOff+cd.idLen] }
	// less orders by distance ascending, ties by docId bytes ascending — the
	// same deterministic order the previous _distance SortIter produced.
	less := func(a, b cand) bool {
		if c := vecf.CompareDistance(a.d, b.d); c != 0 {
			return c < 0
		}
		return bytes.Compare(idOf(a), idOf(b)) < 0
	}
	for cursor.Valid() {
		var err error
		valBuf, err = cursor.AppendValue(valBuf[:0])
		if err != nil {
			return nil, err
		}
		vec, ok, err := p.Float32sByPath(valBuf, vbuf[:0], vi.fieldPath...)
		if err != nil {
			return nil, err
		}
		vbuf = vec
		if !ok || len(vec) != vi.dim {
			if err = cursor.Next(); err != nil {
				return nil, err
			}
			continue
		}
		d := dist(qv, vec)
		if topK > 0 && len(cands) == topK && vecf.CompareDistance(d, cands[0].d) >= 0 {
			// Heap is full and this doc can't beat the current k-th best
			// (on a distance tie the incumbent wins, matching stable order:
			// the incumbent has the smaller docId — ids arrive in ascending
			// cursor order).
			if err = cursor.Next(); err != nil {
				return nil, err
			}
			continue
		}
		key, err := cursor.Key()
		if err != nil {
			return nil, err
		}
		nc := cand{d: d, idOff: uint32(len(arena)), idLen: uint32(len(key))}
		arena = append(arena, key...)
		if topK > 0 {
			// Max-heap by less (root = worst kept candidate).
			if len(cands) == topK {
				cands[0] = nc
				heapSiftDown(cands, 0, less)
			} else {
				cands = append(cands, nc)
				heapSiftUp(cands, len(cands)-1, less)
			}
		} else {
			cands = append(cands, nc)
		}
		if err = cursor.Next(); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(cands, func(a, b cand) int {
		if less(a, b) {
			return -1
		}
		if less(b, a) {
			return 1
		}
		return 0
	})
	out := make([]qplanner.VectorCandidate, len(cands))
	for i, cd := range cands {
		out[i] = qplanner.VectorCandidate{DocId: idOf(cd), Distance: cd.d}
	}
	return out, nil
}

// heapSiftUp/heapSiftDown maintain a max-heap where less(a, b) means a is
// BETTER than b (the root is the worst kept candidate, evicted first).
func heapSiftUp[T any](h []T, i int, less func(a, b T) bool) {
	for i > 0 {
		parent := (i - 1) / 2
		if !less(h[parent], h[i]) {
			return
		}
		h[parent], h[i] = h[i], h[parent]
		i = parent
	}
}

func heapSiftDown[T any](h []T, i int, less func(a, b T) bool) {
	n := len(h)
	for {
		worst := i
		if l := 2*i + 1; l < n && less(h[worst], h[l]) {
			worst = l
		}
		if r := 2*i + 2; r < n && less(h[worst], h[r]) {
			worst = r
		}
		if worst == i {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

// vectorOverFetch is how many ANN candidates to fetch per requested result when
// a residual filter is present, so post-filtering rarely under-fills the limit
// (akin to MongoDB's numCandidates ≈ 10–20× limit guidance).
const vectorOverFetch = 10

// vectorEfCap bounds the auto-sized candidate list so a huge limit + selective
// filter can't trigger a pathologically wide search. Callers that genuinely need
// more set VectorEf explicitly.
const vectorEfCap = 4096

// vectorWidenCap bounds the candidates a $knn without an explicit $ef considers
// when fewer than $k documents pass its filter; a $k past a tenth of it takes
// vectorOverFetch per document instead (knnMaxEf). Each candidate costs a search
// step and a document read in every ANN mode, so a count of them bounds the
// query's latency whatever the collection's size. (Two things it does not count: the
// tombstones an HNSW search passes until compaction, and the vectors of the NProbe
// cells an IVF search reads each time, ever more in a collection that grows without
// a rebuild of the index.)
const vectorWidenCap = 10000

// vectorWideScan is how many vectors a widened IVF search reads per candidate it
// keeps, and one under a filter on _distance from the start. Scoring a stored
// vector costs a fraction of reading its document, so the search picks its
// candidates from more cells than would just hold them.
const vectorWideScan = 4

// CompactVectorIndex rebuilds the named vector index from its live vectors,
// reclaiming the storage and graph quality lost to tombstoned (deleted or
// replaced) nodes and re-densifying labels. It is synchronous and single-writer:
// it holds the write lock for the whole O(live) rebuild, so prefer a maintenance
// window for large indexes. It is a no-op when there is nothing to reclaim or
// for a brute-force index (no graph). Returns ErrIndexNotFound if no vector index
// with that name exists, ErrIterOpen while an iterator of the transaction is
// open on the collection (droppable).
func (c *collection) CompactVectorIndex(ctx context.Context, indexName string) error {
	return c.doDDLTxW(ctx, func(wtx WriteTx, tx *btree.WriteTx) error {
		s, err := c.beginDDL(wtx)
		if err != nil {
			return err
		}
		cur := s.vindexes
		idx := -1
		for i, vi := range cur {
			if vi.info.Name == indexName {
				idx = i
				break
			}
		}
		if idx < 0 {
			return fmt.Errorf("%w: vector index %q", ErrIndexNotFound, indexName)
		}
		vi := cur[idx]
		if vi.unsupported {
			return fmt.Errorf("%w: index %q (mode %s); drop the index and recreate it in another mode", ErrVectorIndexUnsupported, indexName, vi.mode)
		}
		if vi.ix == nil && vi.ivf == nil {
			return nil // brute-force: no index to compact
		}
		// The rebuild recreates the index's namespaces (droppable).
		if err = c.droppable(wtx, s); err != nil {
			return err
		}
		// Recreating the namespaces moves their root pages; MarkSchemaChanged so
		// peers notice and reopen the index with fresh handles. (For IVF this
		// re-trains the centroids from the live set — see vectorIndex.compact.)
		tx.MarkSchemaChanged()
		nvi, err := vi.compact(tx, s.name)
		if err != nil {
			return err
		}
		// An index-set change inside an uncommitted tx, exactly like
		// createIndexes': the version with the compacted index is the
		// transaction's own until the commit, and a rollback (ambient tx,
		// or an error later in this one) discards it with the namespace
		// recreation — nothing is left pointing at freed pages.
		nvi.bindIdentity(s.name)
		next := s.clone()
		next.vindexes = make([]*vectorIndex, len(cur))
		copy(next.vindexes, cur)
		next.vindexes[idx] = nvi
		c.logVersion(wtx, s, next)
		return nil
	})
}

// maybeAutoCompactVectors runs synchronous auto-compaction for any vector index
// whose tombstone ratio crossed its CompactRatio. It is invoked after a
// self-contained write commits. It MUST NOT run inside a caller-managed
// transaction — compaction needs its own committed tx — so it no-ops when ctx
// already carries one (the caller can compact manually after their tx).
func (c *collection) maybeAutoCompactVectors(ctx context.Context) {
	if ctx.Value(ctxKeyTx) != nil {
		return
	}
	vidxs := c.loadVectorIndexes()
	enabled := false
	for _, vi := range vidxs {
		if (vi.ix != nil || vi.ivf != nil) && vi.compactRatio > 0 {
			enabled = true
			break
		}
	}
	if !enabled {
		return
	}
	// The threshold check only reads each index's meta record (live/deleted
	// counts), so a btree read tx — no sketch reload — is enough. A
	// momentarily stale count at worst defers a compaction by one write,
	// which is harmless for this heuristic.
	var due []string
	if rtx, rerr := c.db.btreeDB.BeginReadContext(ctx); rerr == nil {
		c.db.observeCookie(rtx)
		if s, err := c.resolve(rtx); err == nil {
			for _, vi := range s.vindexes {
				if over, err := vi.overThreshold(rtx); err == nil && over {
					due = append(due, vi.info.Name)
				}
			}
		}
		_ = rtx.Rollback()
	}
	for _, name := range due {
		// Best-effort: a concurrent writer may have compacted already, in which
		// case Compact is a no-op. Errors here must not fail the user's write.
		_ = c.CompactVectorIndex(ctx, name)
	}
}

// vectorIndexSeed derives a deterministic level-generation seed per index so a
// reopened index generates the same levels as documents are (re)built. The graph
// itself is persisted, so this only matters for newly inserted nodes after open.
// A collection rename changes the seed for subsequently opened handles; only
// new-insert level draws differ — persisted nodes carry their levels in the
// graph, and HNSW needs the right level distribution, not any particular
// sequence.
func vectorIndexSeed(coll, name string) int64 {
	var h int64 = 1469598103934665603
	for _, s := range []string{coll, ":", name} {
		for i := 0; i < len(s); i++ {
			h ^= int64(s[i])
			h *= 1099511628211
		}
	}
	if h < 0 {
		h = -h
	}
	return h
}
