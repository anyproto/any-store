package anystore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/klauspost/compress/s2"

	"github.com/anyproto/any-store/v2/anyenc"
	"github.com/anyproto/any-store/v2/internal/btree"
	"github.com/anyproto/any-store/v2/internal/qplanner"
)

// IndexStats describes the storage footprint and sketch state of a single index.
type IndexStats struct {
	// Name is the index name.
	Name string

	// Fields are the indexed fields, with leading '-' marking descending order.
	Fields []string

	// Unique reports whether the index enforces a unique constraint.
	Unique bool

	// Sparse reports whether the index skips documents missing the fields.
	Sparse bool

	// Outdated reports that the entries are of another index format and the
	// planner does not use the index: Open could not rebuild it (a unique
	// index whose documents the current format finds duplicate, a document
	// this release rejects), or an older release created it while this
	// process ran. Writes keep maintaining it, so a unique one can reject
	// writes. Drop and recreate it once the data allows.
	Outdated bool

	// EntryCount is the number of entries (key/value pairs) in the index B-tree.
	EntryCount int

	// PayloadBytes is the sum of key+value byte lengths across all entries.
	PayloadBytes int

	// SizeBytes is the physical on-disk size of the index B-tree, computed as
	// its page count (including overflow pages) times the database page size.
	SizeBytes int

	// SketchDocCount is the document count tracked by the index sketch: the
	// stored sketch as the Stats call's transaction sees it, with a write
	// transaction's own uncommitted changes when the call is made inside
	// one. The same holds for SketchSize and SketchDistribution.
	SketchDocCount uint64

	// SketchSize is the number of buckets in the index sketch.
	SketchSize int

	// SketchDistribution summarizes the sketch's bucket frequency distribution.
	SketchDistribution qplanner.SketchDistribution
}

// VectorIndexStats describes a vector (HNSW) index: its parameters, node
// occupancy, and the physical size of its backing namespaces.
type VectorIndexStats struct {
	// Name is the index name.
	Name string

	// Field is the indexed embedding field path.
	Field string

	// Dim is the embedding dimension; Metric is the distance metric.
	Dim    int
	Metric string
	// Mode is the index strategy ("btree" | "hybrid" | "brute" | "ivfsq"; "ivfpq"
	// only for an Unsupported index).
	Mode string
	// Quantization is the stored vector format ("none" | "int8").
	Quantization string
	// Unsupported reports an index built by an earlier version in a mode this
	// one no longer supports (see ErrVectorIndexUnsupported): it is neither
	// searched nor maintained, only its namespace sizes are reported (no
	// counts), and it should be dropped and recreated in a supported mode.
	Unsupported bool

	// M / EfSearch are the HNSW graph parameters.
	M        int
	EfSearch int

	// NodeCount is the number of nodes ever allocated (including tombstones);
	// LiveCount excludes tombstones; DeletedCount is the tombstone count. A high
	// DeletedCount/NodeCount ratio signals that a compaction/rebuild is due.
	NodeCount    int
	LiveCount    int
	DeletedCount int

	// VectorBytes / GraphBytes / MappingBytes / MetaBytes are the on-disk sizes
	// of the vector, adjacency, docId<->label, and meta namespaces respectively.
	// For IVF-SQ the int8 cell records are the vectors (VectorBytes) and the
	// centroid table is the graph (GraphBytes); for an Unsupported IVF-PQ index
	// its re-rank store is the vectors and its codes + codebooks the graph.
	VectorBytes  int
	GraphBytes   int
	MappingBytes int
	MetaBytes    int

	// SizeBytes is the total physical size of the index (sum of the above).
	SizeBytes int
}

// CollectionStats describes the storage footprint of a collection: its
// documents, compression effectiveness and per-index sizes.
type CollectionStats struct {
	// Name is the collection name.
	Name string

	// DocCount is the number of documents in the collection.
	DocCount int

	// StoredDocsBytes is the sum of stored document value bytes. When
	// compression is enabled this counts the compressed form.
	StoredDocsBytes int

	// UncompressedDocsBytes is the sum of document value bytes after
	// decompression. It equals StoredDocsBytes when nothing is compressed.
	UncompressedDocsBytes int

	// CompressionEnabled reports whether compression is active for this
	// collection. Individual documents below anyenc.CompressMinSize are stored
	// uncompressed even when it is enabled.
	CompressionEnabled bool

	// CompressionRatio is UncompressedDocsBytes/StoredDocsBytes. It is 1.0 when
	// nothing is compressed and grows above 1.0 as compression saves space.
	CompressionRatio float64

	// DocsSizeBytes is the physical on-disk size of the collection's document
	// B-tree (page count including overflow pages times the page size).
	DocsSizeBytes int

	// IndexesSizeBytes is the sum of SizeBytes across all range (B-tree) indexes.
	IndexesSizeBytes int

	// VectorIndexesSizeBytes is the sum of SizeBytes across all vector indexes.
	VectorIndexesSizeBytes int

	// FtsIndexesSizeBytes is the sum of SizeBytes across all full-text indexes.
	FtsIndexesSizeBytes int

	// TotalSizeBytes is DocsSizeBytes + IndexesSizeBytes + VectorIndexesSizeBytes
	// + FtsIndexesSizeBytes.
	TotalSizeBytes int

	// Indexes holds per-(range-)index statistics.
	Indexes []IndexStats

	// VectorIndexes holds per-vector-index statistics.
	VectorIndexes []VectorIndexStats

	// FtsIndexes holds per-full-text-index statistics.
	FtsIndexes []FtsIndexStats
}

// FtsIndexStats reports the storage and corpus statistics of a full-text index.
type FtsIndexStats struct {
	// Name is the index name; Fields are the indexed text fields.
	Name   string
	Fields []string

	// DocCount is the number of documents currently indexed (documents with no
	// indexable text are excluded). VocabSize is the number of distinct terms.
	// TotalTokens is the sum of all document lengths in tokens; AvgDocLen is the
	// mean (TotalTokens/DocCount) — the BM25 length-normalization baseline.
	DocCount    int
	VocabSize   int
	TotalTokens int
	AvgDocLen   float64

	// PostingsBytes / VocabBytes / DocmapBytes / DocinfoBytes / MetaBytes are the
	// on-disk sizes of the five namespaces (the postings dominate).
	PostingsBytes int
	VocabBytes    int
	DocmapBytes   int
	DocinfoBytes  int
	MetaBytes     int

	// SizeBytes is the total physical size of the index (sum of the five).
	SizeBytes int
}

// Stats walks the collection's document and index B-trees and reports their
// storage footprint, compression effectiveness and per-index sketch state.
//
// It performs a full scan of the collection and is therefore O(documents +
// index entries); it is intended for diagnostics, not hot paths. All figures
// are read within a single read transaction and are mutually consistent.
// Called with the context of a write transaction it reports that
// transaction's state; if the collection has a full-text index, the postings
// the transaction has buffered — for the full-text indexes of every
// collection — are written into it first.
func (c *collection) Stats(ctx context.Context) (stats CollectionStats, err error) {
	if err = c.alive(); err != nil {
		return
	}
	stats.CompressionEnabled = !c.compressionDisabled()
	pageSize := int(c.db.btreeDB.PageSize())

	err = c.db.doReadTx(ctx, func(tx *btree.ReadTx) error {
		s, rErr := c.resolve(tx)
		if rErr != nil {
			return rErr
		}
		// Inside a write transaction the full-text counters are ahead of
		// the postings and the vocabulary until the buffer is flushed.
		if len(s.ftsIndexes) > 0 {
			if rErr = c.db.flushFtsPendingFor(tx); rErr != nil {
				return rErr
			}
		}
		stats.Name = s.name
		indexes, vindexes, ftsindexes := s.indexes, s.vindexes, s.ftsIndexes
		var sketchRow []byte

		// Documents: scan the collection B-tree summing stored and
		// uncompressed value sizes.
		cursor := tx.NewCursor(s.ns)
		defer cursor.Close()
		if cErr := cursor.First(); cErr != nil {
			return cErr
		}
		for cursor.Valid() {
			val, vErr := cursor.Value()
			if vErr != nil {
				return vErr
			}
			stats.DocCount++
			stats.StoredDocsBytes += len(val)
			uncompressed, uErr := uncompressedDocLen(val)
			if uErr != nil {
				return uErr
			}
			stats.UncompressedDocsBytes += uncompressed
			if nErr := cursor.Next(); nErr != nil {
				return nErr
			}
		}

		// Physical size of the document B-tree.
		docSize, dErr := tx.NamespaceSize(s.ns)
		if dErr != nil {
			return dErr
		}
		stats.DocsSizeBytes = docSize.TotalPages() * pageSize

		// Per-index statistics.
		for _, idx := range indexes {
			idxSize, iErr := tx.NamespaceSize(idx.ns)
			if iErr != nil {
				return iErr
			}
			is := IndexStats{
				Name:         idx.info.Name,
				Fields:       append([]string(nil), idx.info.Fields...),
				Unique:       idx.info.Unique,
				Sparse:       idx.info.Sparse,
				Outdated:     idx.outdated,
				EntryCount:   idxSize.Entries,
				PayloadBytes: idxSize.PayloadBytes,
				SizeBytes:    idxSize.TotalPages() * pageSize,
			}
			var sk *qplanner.IndexSketch
			if sk, sketchRow, iErr = c.statsSketch(tx, s.name, idx, sketchRow); iErr != nil {
				return iErr
			}
			if sk != nil {
				is.SketchDocCount = sk.GetDocCount()
				is.SketchSize = sk.Size
				// Report the full-key level — the most saturated, matching the
				// pre-multi-level single-sketch semantics.
				is.SketchDistribution = sk.Distribution(sk.NumLevels() - 1)
			}
			stats.IndexesSizeBytes += is.SizeBytes
			stats.Indexes = append(stats.Indexes, is)
		}

		// Per-vector-index statistics.
		for _, vi := range vindexes {
			// IVF backend: sum its btree namespaces (int8 vectors + centroids + maps).
			if vi.ivf != nil {
				vs, vErr := vi.ivf.Stats(tx)
				if vErr != nil {
					return vErr
				}
				pages := func(ns btree.NamespaceSize) int { return ns.TotalPages() * pageSize }
				vstat := VectorIndexStats{
					Name:         vi.info.Name,
					Field:        vi.info.Vector.Field,
					Dim:          vs.Dim,
					Metric:       vi.info.Vector.Metric.toVindex().String(),
					Mode:         vi.mode.String(),
					Quantization: "int8", // IVF-SQ cells are always int8
					NodeCount:    int(vs.Count),
					LiveCount:    int(vs.Count),
					VectorBytes:  pages(vs.Cell) + pages(vs.Vec), // the int8 records, replicated per closure cell
					GraphBytes:   pages(vs.CB),                   // coarse centroids
					MappingBytes: pages(vs.Doc) + pages(vs.Lbl),
					MetaBytes:    pages(vs.Meta),
				}
				vstat.SizeBytes = vstat.VectorBytes + vstat.GraphBytes + vstat.MappingBytes + vstat.MetaBytes
				stats.VectorIndexesSizeBytes += vstat.SizeBytes
				stats.VectorIndexes = append(stats.VectorIndexes, vstat)
				continue
			}
			// Brute-force mode keeps no index data: report metadata only, zero
			// bytes. An unsupported index's data is never decoded, but its
			// namespaces still hold it — their sizes are what a drop reclaims.
			if vi.ix == nil {
				vstat := VectorIndexStats{
					Name:         vi.info.Name,
					Field:        vi.info.Vector.Field,
					Dim:          vi.dim,
					Metric:       vi.info.Vector.Metric.toVindex().String(),
					Mode:         vi.mode.String(),
					Quantization: vi.info.Vector.Quantization.toVindex().String(),
					Unsupported:  vi.unsupported,
				}
				if vi.unsupported {
					if err := vi.unsupportedSizes(tx, s.name, &vstat); err != nil {
						return err
					}
					stats.VectorIndexesSizeBytes += vstat.SizeBytes
				}
				stats.VectorIndexes = append(stats.VectorIndexes, vstat)
				continue
			}
			vs, vErr := vi.ix.Stats(tx)
			if vErr != nil {
				return vErr
			}
			pages := func(ns btree.NamespaceSize) int { return ns.TotalPages() * pageSize }
			vstat := VectorIndexStats{
				Name:         vi.info.Name,
				Field:        vi.info.Vector.Field,
				Dim:          vs.Dim,
				Metric:       vs.Metric.String(),
				Mode:         vi.mode.String(),
				Quantization: vs.Quantization.String(),
				M:            vs.M,
				EfSearch:     vs.EfSearch,
				NodeCount:    vs.NodeCount,
				LiveCount:    vs.LiveCount,
				DeletedCount: vs.DeletedCount,
				VectorBytes:  pages(vs.Vec),
				GraphBytes:   pages(vs.Adj),
				MappingBytes: pages(vs.Doc) + pages(vs.Lbl),
				MetaBytes:    pages(vs.Meta),
			}
			vstat.SizeBytes = vstat.VectorBytes + vstat.GraphBytes + vstat.MappingBytes + vstat.MetaBytes
			stats.VectorIndexesSizeBytes += vstat.SizeBytes
			stats.VectorIndexes = append(stats.VectorIndexes, vstat)
		}

		// Per-full-text-index statistics.
		for _, fx := range ftsindexes {
			fs, fErr := fx.computeStats(tx, pageSize)
			if fErr != nil {
				return fErr
			}
			stats.FtsIndexesSizeBytes += fs.SizeBytes
			stats.FtsIndexes = append(stats.FtsIndexes, fs)
		}
		return nil
	})
	if err != nil {
		return CollectionStats{}, err
	}

	stats.TotalSizeBytes = stats.DocsSizeBytes + stats.IndexesSizeBytes +
		stats.VectorIndexesSizeBytes + stats.FtsIndexesSizeBytes
	if stats.StoredDocsBytes > 0 {
		stats.CompressionRatio = float64(stats.UncompressedDocsBytes) / float64(stats.StoredDocsBytes)
	} else {
		stats.CompressionRatio = 1.0
	}
	return stats, nil
}

// uncompressedDocLen returns the logical (decompressed) length of a stored
// document value. Values that are not S2-compressed objects are returned at
// their stored length.
func uncompressedDocLen(val []byte) (int, error) {
	if len(val) < 5 || val[0] != byte(anyenc.TypeCompressedObjectS2) {
		return len(val), nil
	}
	compLen := binary.BigEndian.Uint32(val[1:5])
	if int(compLen) > len(val)-5 {
		return 0, fmt.Errorf("anystore: corrupted compressed document: declared %d bytes, have %d", compLen, len(val)-5)
	}
	n, err := s2.DecodedLen(val[5 : 5+compLen])
	if err != nil {
		return 0, err
	}
	return n, nil
}

// statsSketch returns the sketch Stats reports for idx in tx, with buf, the
// scratch the row was read into, for the next index.
//
// The published sketch is not it: that one is the planner's, shared by
// transactions at different snapshots and not snapshot-isolated (see
// qplanner.IndexSketch), while Stats reports the sketch of the same
// snapshot as the documents its transaction counts. So a read transaction
// reports the stored row as its snapshot has it, decoded into a sketch of
// its own: an empty one for no row or for bytes that do not decode, which is
// what an open loads (loadSketchAtOpen) and need not agree with the
// documents, and the error for a read that failed. A write
// transaction reports the live sketch, which resolve brought up to the
// stored row at its first use of the collection (refreshLiveSketches) and
// which holds its own uncommitted changes since.
func (c *collection) statsSketch(tx *btree.ReadTx, collName string, idx *index, buf []byte) (*qplanner.IndexSketch, []byte, error) {
	if tx.IsWriteTx() {
		return idx.sketch, buf, nil
	}
	sk := qplanner.NewIndexSketch(qplanner.DefaultSketchSize, len(idx.fieldPaths))
	data, err := c.readSketchRow(tx, sketchKey(collName, idx.info.Name), buf[:0])
	if err != nil {
		if errors.Is(err, btree.ErrKeyNotFound) {
			return sk, buf, nil
		}
		return nil, buf, err
	}
	sk.UnmarshalBinary(data)
	return sk, data, nil
}
