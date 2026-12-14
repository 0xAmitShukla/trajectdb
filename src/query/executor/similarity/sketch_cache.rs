//! Sparse, physical-row sketch cache. Batches amortize locking and allocation;
//! neither a filter's row list nor a query vector is part of the lookup key.

use std::collections::VecDeque;
use std::sync::{Arc, LazyLock, RwLock, Weak};

use super::{ColumnarSegment, FastHashMap, Span};

const MAX_BYTES: usize = 64 * 1024 * 1024;
// Admit a stable prefix, counting hits too. Otherwise a sequential scan larger
// than the FIFO would evict every warm row just before visiting it again.
pub(super) const SCAN_BUDGET: usize = MAX_BYTES / 2;
static CACHE: LazyLock<RwLock<Cache>> = LazyLock::new(RwLock::default);

#[derive(Clone, Copy)]
pub(super) enum Source<'a> {
    Segment(&'a Arc<ColumnarSegment>),
    Memtable(&'a [Arc<Span>]),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Row {
    Segment(usize, u32),
    Memtable(usize),
}

// A weak identity prevents address reuse across flush, compaction or reopen,
// without keeping any payloads alive. Memtable snapshot offsets are not stable.
enum Owners {
    Segment(Weak<ColumnarSegment>, Box<[u32]>),
    Memtable(Box<[Weak<Span>]>),
}

struct Block {
    owners: Owners,
    vectors: Vec<f32>,
    dim: usize,
    bytes: usize,
}

impl Block {
    fn keys(&self) -> impl Iterator<Item = Row> + '_ {
        (0..self.vectors.len() / self.dim).map(move |i| match &self.owners {
            Owners::Segment(seg, rows) => Row::Segment(seg.as_ptr() as usize, rows[i]),
            Owners::Memtable(spans) => Row::Memtable(spans[i].as_ptr() as usize),
        })
    }
}

#[derive(Default)]
struct Cache {
    blocks: VecDeque<Block>,
    first: usize,
    positions: FastHashMap<Row, (usize, usize)>,
    bytes: usize,
}

impl Cache {
    fn get(&self, key: Row, dim: usize) -> Option<&[f32]> {
        let &(id, i) = self.positions.get(&key)?;
        let block = self.blocks.get(id.wrapping_sub(self.first))?;
        (dim == block.dim).then(|| &block.vectors[i * dim..(i + 1) * dim])
    }

    fn insert(&mut self, block: Block) {
        while self.bytes + block.bytes > MAX_BYTES {
            let Some(old) = self.blocks.pop_front() else {
                return;
            };
            for key in old.keys() {
                // A concurrent fill can have published a newer copy of the same row.
                if self
                    .positions
                    .get(&key)
                    .is_some_and(|&(id, _)| id == self.first)
                {
                    self.positions.remove(&key);
                }
            }
            self.first = self.first.wrapping_add(1);
            self.bytes -= old.bytes;
        }
        let id = self.first.wrapping_add(self.blocks.len());
        for (i, key) in block.keys().enumerate() {
            self.positions.insert(key, (id, i));
        }
        self.bytes += block.bytes;
        self.blocks.push_back(block);
    }
}

impl Source<'_> {
    /// Include weakly held allocations, hash buckets and batch overhead.
    pub(super) fn bytes(self, rows: usize, elements: usize) -> usize {
        let pinned = match self {
            Self::Segment(_) => size_of::<ColumnarSegment>(),
            Self::Memtable(_) => rows * size_of::<Span>(),
        };
        elements * size_of::<f32>() + rows * 128 + pinned + 256
    }

    /// Visit only qualifying live rows. Compact misses in place in physical order
    /// so a partial cache hit still needs just one batched segment read.
    pub(super) fn misses(
        self,
        rows: &mut [u32],
        dim: usize,
        mut hit: impl FnMut(usize, &[f32]),
    ) -> usize {
        let Ok(cache) = CACHE.read() else {
            return rows.len();
        };
        let mut missing = 0;
        for i in 0..rows.len() {
            let row = rows[i];
            let key = match self {
                Self::Segment(seg) => Row::Segment(Arc::as_ptr(seg) as usize, row),
                Self::Memtable(spans) => Row::Memtable(Arc::as_ptr(&spans[row as usize]) as usize),
            };
            if let Some(v) = cache.get(key, dim) {
                hit(row as usize, v);
            } else {
                rows[missing] = row;
                missing += 1;
            }
        }
        missing
    }

    pub(super) fn insert(self, rows: &[u32], vectors: Vec<f32>, dim: usize) {
        let bytes = self.bytes(rows.len(), vectors.capacity());
        let owners = match self {
            Self::Segment(seg) => Owners::Segment(Arc::downgrade(seg), rows.into()),
            Self::Memtable(spans) => Owners::Memtable(
                rows.iter()
                    .map(|&i| Arc::downgrade(&spans[i as usize]))
                    .collect(),
            ),
        };
        if let Ok(mut cache) = CACHE.write() {
            cache.insert(Block {
                owners,
                vectors,
                dim,
                bytes,
            });
        }
    }
}
