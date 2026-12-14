# Research lineage

This reading guide connects published algorithms to code paths. Use the [architecture overview](../ARCHITECTURE.md) for deployed behavior and [compression profiles](lossless-compression.md) for build dependencies and tuning.

## Compression and storage {#storage}

| Technique | Reference | Implementation |
| --- | --- | --- |
| Dictionary compression | Ziv and Lempel, *A Universal Algorithm for Sequential Data Compression* | [LZ4 block codec](https://github.com/future-agi/trajectdb/blob/main/src/codec/lz4.rs) and the [adaptive frame encoder](https://github.com/future-agi/trajectdb/blob/main/src/codec/compress.rs). The full build also uses native libzstd. |
| Floating-point encoding | Pelkonen and colleagues, *Gorilla*, and Afroozeh and colleagues, *ALP* | [Column codecs](https://github.com/future-agi/trajectdb/blob/main/src/codec/columnar.rs) can exploit repeated float bits or decimal scaling. |
| Content addressing | Merkle, *Secrecy, Authentication, and Public Key Systems* | [Message chains](https://github.com/future-agi/trajectdb/blob/main/src/storage/merkle_dag.rs) refer to earlier prefixes by hash. Stateless span records carry messages inline instead. |
| Log-structured merge trees | O'Neil and colleagues, *The Log-Structured Merge-Tree* | [Evaluation records](https://github.com/future-agi/trajectdb/blob/main/src/storage/eval_lsm.rs) move from a memory buffer to sorted files. |
| Probabilistic membership | Bloom, *Space/Time Trade-offs in Hash Coding with Allowable Errors* | [Skip filters](https://github.com/future-agi/trajectdb/blob/main/src/storage/bloom.rs) rule out some segment reads. A possible match still requires checking the row. |

## Search and distributed execution {#search}

| Technique | Reference | Implementation |
| --- | --- | --- |
| Lexical ranking | Robertson and Zaragoza, *The Probabilistic Relevance Framework* | [Full-text index](https://github.com/future-agi/trajectdb/blob/main/src/storage/fulltext.rs) and [ranking behavior](../guides/vector-and-hybrid-search.md). |
| Approximate neighbors | Malkov and Yashunin, *Efficient and Robust Approximate Nearest Neighbor Search Using Hierarchical Navigable Small World Graphs* | [HNSW search](https://github.com/future-agi/trajectdb/blob/main/src/storage/vector.rs) builds a graph over vectors. The query sketch in text-only hybrid search is lexical. |
| Rank fusion | Cormack, Clarke and Buettcher, *Reciprocal Rank Fusion Outperforms Condorcet and Individual Rank Learning Methods* | [Hybrid ranking](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) merges candidate positions. Results depend on candidate coverage. |
| Replicated logs | Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm* | [Multi-Raft](https://github.com/future-agi/trajectdb/blob/main/src/cluster/multi_raft.rs) is an optional shard write path. See [deployment modes](deployment-modes.md). |

## Limits {#limits}

The [local WAL](durability.md) provides redo replay. [PITR](failure-model.md#pitr) depends on retaining history. In stateless mode, local scratch records are lost on restart and named state objects require a single writer per prefix.

## Not supported

An algorithm's published scale or performance does not establish a capacity guarantee for this database. Consult the [measured workload](../ARCHITECTURE.md#limits) and verify the intended deployment independently.
