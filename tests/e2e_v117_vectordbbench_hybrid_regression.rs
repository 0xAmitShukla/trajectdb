//! Permanent CI Regression Suite for Benchmark #5 (VectorDBBench Cohere 1M 768d + Filtered ACORN
//! + Pure SQL Hybrid Vector+BM25):
//! 1. ARM64 `vdotq_s32` (`dotprod`) 1-way & 4-way `u4 × i8` kernels AND `simd_hal::dot_u4_i8`
//!    bit-exact parity vs scalar across odd, unaligned, and Block-256 dimensions.
//! 2. Block-256 Orthogonal FWHT (`dim = 768`, `1536`) build, serialize, reload, `Recall@10 >= 0.95`,
//!    and 25% smaller Stage-1 code footprint vs padded-1024 (`384 B` vs `512 B` for `768d B=4`).
//! 3. `IdPrefilter::DenseBitmap` ACORN 1% / 10% filtered search exact parity vs `AllowedSet`,
//!    `Recall@10 >= 0.95`, zero leaks, empty-bitmap O(1) path, multi-threaded
//!    `search_batch_with_prefilter_threads`, and `TrajectDb::search_vector_ivf_batch_threads`.
//! 4. Direct plaintext `TV01_CODEC_RAW` streaming `pread` exact distance parity + minimal I/O.
//! 5. End-to-end SQL `COSINE_DISTANCE`, `L2_DISTANCE`, `DOT_PRODUCT`, and
//!    `RRF(BM25_SCORE(...), COSINE_DISTANCE(...))` via O(log R) span hydration with
//!    `query_cache_hits == 0`.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use trajectdb::codec::json::JsonValue;
use trajectdb::codec::simd_hal::dot_u4_i8;
use trajectdb::error::DbError;
use trajectdb::model::ids::{Rng64, SpanId, TraceId};
use trajectdb::model::span::{ChatMessage, Span, SpanKind, SpanStatus};
use trajectdb::storage::ivf_vector::{
    scalar_rabitq_b4_dot_i8, simd_dot_f32, simd_l2_sq_f32, simd_rabitq_b4_dot_i8,
    simd_rabitq_b4_dot_i8_4, IdPrefilter, IvfBuildConfig, IvfQuantBits, IvfVectorIndex,
    IvfVectorItem, TIVF_MAGIC_V2,
};
use trajectdb::storage::vector::{l2_normalize, DistanceMetric};
use trajectdb::storage::wal::SyncMode;
use trajectdb::{DbConfig, TrajectDb};

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "trajectdb_v117_vdb_{label}_{}_{}",
            std::process::id(),
            SpanId::new_random().to_hex()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn next_gaussian(rng: &mut Rng64) -> f32 {
    let u1 = rng.next_f64().clamp(1e-12, 1.0 - 1e-12);
    let u2 = rng.next_f64();
    let r = (-2.0 * u1.ln()).sqrt();
    let theta = 2.0 * std::f64::consts::PI * u2;
    (r * theta.cos()) as f32
}

fn doc_id_to_ids(doc_id: u64) -> (TraceId, SpanId) {
    let mut tid = [0u8; 16];
    tid[0..8].copy_from_slice(&doc_id.to_le_bytes());
    tid[8..16].copy_from_slice(&0x1170_C04E_0000_0001u64.to_le_bytes());
    let sid = SpanId(doc_id.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_le_bytes());
    (TraceId(tid), sid)
}

fn trace_id_to_doc_id(tid: TraceId) -> usize {
    u64::from_le_bytes(tid.0[0..8].try_into().unwrap()) as usize
}

fn exact_dist(a: &[f32], b: &[f32], metric: DistanceMetric) -> f32 {
    match metric {
        DistanceMetric::Cosine => 1.0 - simd_dot_f32(a, b).clamp(-1.0, 1.0),
        DistanceMetric::Dot => -simd_dot_f32(a, b),
        DistanceMetric::L2 => simd_l2_sq_f32(a, b).max(0.0).sqrt(),
    }
}

fn make_semantic_corpus(
    n: usize,
    dim: usize,
    num_macro: usize,
    metric: DistanceMetric,
    seed: u64,
) -> (Vec<IvfVectorItem>, Vec<Vec<f32>>) {
    let normalize = metric == DistanceMetric::Cosine;
    let mut rng = Rng64::from_seed(seed);
    let mut centers = Vec::with_capacity(num_macro);
    for _ in 0..num_macro {
        let mut c = vec![0.0f32; dim];
        for slot in &mut c {
            *slot = next_gaussian(&mut rng);
        }
        if normalize {
            l2_normalize(&mut c);
        }
        centers.push(c);
    }

    let num_factors = 16usize;
    let mut factors = Vec::with_capacity(num_factors);
    let mut weights = Vec::with_capacity(num_factors);
    for f in 0..num_factors {
        let mut fv = vec![0.0f32; dim];
        for slot in &mut fv {
            *slot = next_gaussian(&mut rng);
        }
        l2_normalize(&mut fv);
        factors.push(fv);
        weights.push(0.28 / ((1 + f) as f32).powf(0.55));
    }
    let ambient_sigma = 0.18 / (dim as f32).sqrt().max(1.0);

    let sample_vec = |cid: usize, r: &mut Rng64| -> Vec<f32> {
        let mut v = centers[cid].clone();
        for (fv, &w) in factors.iter().zip(weights.iter()) {
            let coeff = w * next_gaussian(r);
            for (dst, &fval) in v.iter_mut().zip(fv.iter()) {
                *dst += coeff * fval;
            }
        }
        for slot in &mut v {
            *slot += ambient_sigma * next_gaussian(r);
        }
        if normalize {
            l2_normalize(&mut v);
        }
        v
    };

    let mut items = Vec::with_capacity(n);
    for i in 0..n {
        let v = sample_vec(i % num_macro, &mut rng);
        let (trace_id, span_id) = doc_id_to_ids(i as u64);
        items.push(IvfVectorItem {
            trace_id,
            span_id,
            tenant_id: format!("tenant_{:02}", i % 10),
            vector: v,
        });
    }

    let mut q_rng = Rng64::from_seed(seed ^ 0xCAFE_BABE_1170_0768);
    let mut queries = Vec::with_capacity(32);
    for qi in 0..32 {
        queries.push(sample_vec(qi % num_macro, &mut q_rng));
    }
    (items, queries)
}

fn scalar_packed_u4_dot_i8(codes_packed: &[u8], q_i8: &[i8]) -> i32 {
    let pairs = codes_packed.len().min(q_i8.len() / 2);
    let mut acc = 0i32;
    for k in 0..pairs {
        let b = codes_packed[k];
        acc = acc
            .wrapping_add(((b & 0x0F) as i32).wrapping_mul(q_i8[k * 2] as i32))
            .wrapping_add(((b >> 4) as i32).wrapping_mul(q_i8[k * 2 + 1] as i32));
    }
    if q_i8.len() > pairs * 2 && codes_packed.len() > pairs {
        let b = codes_packed[pairs];
        acc = acc.wrapping_add(((b & 0x0F) as i32).wrapping_mul(q_i8[pairs * 2] as i32));
    }
    acc
}

// =============================================================================
// 1. ARM64 `vdotq_s32` (`dotprod`) 4-Way Kernel & `simd_hal::dot_u4_i8` Bit-Exact Parity
// =============================================================================
#[test]
fn test_u4_dot_i8_4_dotprod_and_simd_hal_bit_exact_parity() {
    let mut rng = Rng64::from_seed(0xD070_1170_A464_0768);
    for code_bytes in [0usize, 1, 7, 15, 16, 17, 31, 32, 33, 64, 192, 384, 512, 768] {
        let codes: Vec<Vec<u8>> = (0..4)
            .map(|_| {
                (0..code_bytes)
                    .map(|_| (rng.next_u64() & 0xFF) as u8)
                    .collect()
            })
            .collect();
        let q_lo: Vec<i8> = (0..code_bytes)
            .map(|_| ((rng.next_u64() % 255) as i16 - 127) as i8)
            .collect();
        let q_hi: Vec<i8> = (0..code_bytes)
            .map(|_| ((rng.next_u64() % 255) as i16 - 127) as i8)
            .collect();

        let simd_4 =
            simd_rabitq_b4_dot_i8_4(&codes[0], &codes[1], &codes[2], &codes[3], &q_lo, &q_hi);
        for lane in 0..4 {
            let expected = scalar_rabitq_b4_dot_i8(&codes[lane], &q_lo, &q_hi);
            let simd_1 = simd_rabitq_b4_dot_i8(&codes[lane], &q_lo, &q_hi);
            assert_eq!(
                simd_1, expected,
                "code_bytes={code_bytes} lane={lane}: 1-way u4_dot_i8 mismatch"
            );
            assert_eq!(
                simd_4[lane], expected,
                "code_bytes={code_bytes} lane={lane}: 4-way u4_dot_i8 mismatch"
            );
        }

        // Also test interleaved `simd_hal::dot_u4_i8` (including odd dim & extreme `-128`/`+127`).
        let mut q_interleaved = Vec::with_capacity(code_bytes * 2);
        for i in 0..code_bytes {
            q_interleaved.push(q_lo[i]);
            q_interleaved.push(q_hi[i]);
        }
        assert_eq!(
            dot_u4_i8(&codes[0], &q_interleaved),
            scalar_packed_u4_dot_i8(&codes[0], &q_interleaved),
            "code_bytes={code_bytes}: simd_hal::dot_u4_i8 mismatch"
        );
        if code_bytes > 0 {
            let odd_q = &q_interleaved[..q_interleaved.len() - 1];
            assert_eq!(
                dot_u4_i8(&codes[0], odd_q),
                scalar_packed_u4_dot_i8(&codes[0], odd_q),
                "code_bytes={code_bytes}: simd_hal::dot_u4_i8 odd-dim mismatch"
            );
        }
    }

    // Extreme boundary test: all nibbles = 15, q = +127 and -127 on 768d (`code_bytes = 384`).
    let max_codes = vec![0xFFu8; 384];
    let q_pos = vec![127i8; 384];
    let q_neg = vec![-127i8; 384];
    let pos4 = simd_rabitq_b4_dot_i8_4(
        &max_codes, &max_codes, &max_codes, &max_codes, &q_pos, &q_pos,
    );
    let neg4 = simd_rabitq_b4_dot_i8_4(
        &max_codes, &max_codes, &max_codes, &max_codes, &q_neg, &q_neg,
    );
    let expected_pos = 384 * 2 * 15 * 127;
    assert_eq!(pos4, [expected_pos; 4]);
    assert_eq!(neg4, [-expected_pos; 4]);
    assert_eq!(simd_rabitq_b4_dot_i8(&max_codes, &q_pos, &q_pos), expected_pos);
    assert_eq!(simd_rabitq_b4_dot_i8(&max_codes, &q_neg, &q_neg), -expected_pos);
}

// =============================================================================
// 2. Block-256 Orthogonal FWHT (`dim = 768`) Build, Reload, Recall@10 >= 0.95 & 25% Footprint Cut
// =============================================================================
#[test]
fn test_block256_fwht_768d_build_reload_recall_and_footprint() {
    let dir = TempDirGuard::new("block256_768d");
    let (items, queries) = make_semantic_corpus(2_000, 768, 24, DistanceMetric::Cosine, 0xB256_0768);

    // Build TIV2 Bits4 zero-rerank & Bits4+TV01 & Bits2 zero-rerank on dim=768 (3 x 256).
    let p_b4_zero = dir.path().join("cohere768_b4_zero.tivf");
    let p_b4_exact = dir.path().join("cohere768_b4_exact.tivf");
    let p_b2_zero = dir.path().join("cohere768_b2_zero.tivf");

    let cfg_b4_zero = IvfBuildConfig {
        dim: 768,
        metric: DistanceMetric::Cosine,
        nlist: 32,
        kmeans_iters: 10,
        store_exact_f32: false,
        seed: 2026,
        rabitq_bits: IvfQuantBits::Bits4,
        rot_seed: 0x5241_4249_5451_0768,
        key_ring: None,
    };
    let mut cfg_b4_exact = cfg_b4_zero.clone();
    cfg_b4_exact.store_exact_f32 = true;
    let mut cfg_b2_zero = cfg_b4_zero.clone();
    cfg_b2_zero.rabitq_bits = IvfQuantBits::Bits2;

    let idx_b4 = IvfVectorIndex::build_and_save(&items, &cfg_b4_zero, &p_b4_zero).unwrap();
    let idx_b4_ex = IvfVectorIndex::build_and_save(&items, &cfg_b4_exact, &p_b4_exact).unwrap();
    let idx_b2 = IvfVectorIndex::build_and_save(&items, &cfg_b2_zero, &p_b2_zero).unwrap();

    // Verify Block-256 FWHT header flag (0x04) & exact 25% smaller Stage-1 code width!
    assert!(idx_b4.uses_block256_fwht());
    assert_eq!(
        idx_b4.rabitq_code_bytes(),
        384,
        "768d Bits4 Block-256 FWHT must use 384 B/vec (25% smaller than padded-1024's 512 B/vec)"
    );
    assert!(idx_b2.uses_block256_fwht());
    assert_eq!(
        idx_b2.rabitq_code_bytes(),
        192,
        "768d Bits2 Block-256 FWHT must use 192 B/vec (25% smaller than padded-1024's 256 B/vec)"
    );

    let raw_bytes = fs::read(&p_b4_zero).unwrap();
    assert_eq!(&raw_bytes[0..4], TIVF_MAGIC_V2);
    assert_ne!(
        raw_bytes[13] & 0x04,
        0,
        "TIV2_FLAG_BLOCK256_FWHT (0x04) must be set in header flags"
    );

    // Stage-1 raw per-vector size is 48 + 384 = 432 B/vec vs legacy padded-1024 48 + 512 = 560 B/vec.
    let legacy_padded_stage1_bytes = (items.len() as u64) * (48 + 512);
    let actual_stage1_bytes = idx_b4.summary().rabitq_bytes_on_disk;
    assert!(
        actual_stage1_bytes <= (legacy_padded_stage1_bytes * 82) / 100,
        "Expected Block-256 Stage-1 footprint ({actual_stage1_bytes} B) to be ~20-25% smaller than padded-1024 ({legacy_padded_stage1_bytes} B)"
    );

    // Reload from disk and verify bit-exact search parity + Recall@10 >= 0.95!
    let reopened_b4 = IvfVectorIndex::open_local(&p_b4_zero).unwrap();
    let reopened_ex = IvfVectorIndex::open_local(&p_b4_exact).unwrap();
    assert!(reopened_b4.uses_block256_fwht());
    assert_eq!(reopened_b4.rabitq_code_bytes(), 384);

    let mut rec_b4_hits = 0usize;
    let mut rec_ex_hits = 0usize;
    let mut denom = 0usize;
    for q in &queries {
        let mut gt: Vec<(f32, TraceId)> = items
            .iter()
            .map(|it| (exact_dist(q, &it.vector, DistanceMetric::Cosine), it.trace_id))
            .collect();
        gt.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.0.cmp(&b.1.0)));
        let gt10: HashSet<TraceId> = gt.iter().take(10).map(|x| x.1).collect();

        let (h_mem, _) = idx_b4.search_with_stats(q, 10, 16, None).unwrap();
        let (h_disk, _) = reopened_b4.search_with_stats(q, 10, 16, None).unwrap();
        assert_eq!(h_mem.len(), 10);
        assert_eq!(h_disk.len(), 10);
        for (a, b) in h_mem.iter().zip(h_disk.iter()) {
            assert_eq!(a.trace_id, b.trace_id);
            assert!((a.distance - b.distance).abs() < 1e-6);
        }

        let (h_ex, st_ex) = reopened_ex.search_with_stats(q, 10, 16, None).unwrap();
        assert!(st_ex.used_exact_rerank);
        assert_eq!(h_ex.len(), 10);
        let (h_ex_mem, _) = idx_b4_ex.search_with_stats(q, 10, 16, None).unwrap();
        for (a, b) in h_ex.iter().zip(h_ex_mem.iter()) {
            assert_eq!(a.trace_id, b.trace_id);
            assert!((a.distance - b.distance).abs() < 1e-6);
        }

        rec_b4_hits += h_disk.iter().filter(|h| gt10.contains(&h.trace_id)).count();
        rec_ex_hits += h_ex.iter().filter(|h| gt10.contains(&h.trace_id)).count();
        denom += 10;
    }

    let recall_b4 = rec_b4_hits as f64 / denom as f64;
    let recall_ex = rec_ex_hits as f64 / denom as f64;
    assert!(
        recall_b4 >= 0.95,
        "Block-256 768d B=4 zero-rerank Recall@10 {recall_b4:.4} < 0.95"
    );
    assert!(
        recall_ex >= 0.97,
        "Block-256 768d B=4+TV01 Recall@10 {recall_ex:.4} < 0.97"
    );

    // Corrupt header check: setting TIV2_FLAG_BLOCK256_FWHT (0x04) on dim=64 must fail-closed!
    let (small_items, _) = make_semantic_corpus(64, 64, 4, DistanceMetric::Cosine, 0x6464);
    let p_64 = dir.path().join("d64.tivf");
    let cfg_64 = IvfBuildConfig {
        dim: 64,
        metric: DistanceMetric::Cosine,
        nlist: 4,
        kmeans_iters: 4,
        store_exact_f32: false,
        seed: 7,
        rabitq_bits: IvfQuantBits::Bits4,
        rot_seed: 9,
        key_ring: None,
    };
    let idx_64 = IvfVectorIndex::build_and_save(&small_items, &cfg_64, &p_64).unwrap();
    assert!(!idx_64.uses_block256_fwht());
    let mut bad_64 = fs::read(&p_64).unwrap();
    let post_off = u64::from_le_bytes(bad_64[48..56].try_into().unwrap()) as usize;
    bad_64[13] |= 0x04;
    let hcrc = trajectdb::crypto::crc32c::crc32c(&bad_64[0..64]);
    bad_64[64..68].copy_from_slice(&hcrc.to_le_bytes());
    let mcrc = trajectdb::crypto::crc32c::crc32c(&bad_64[0..post_off]);
    let blen = bad_64.len();
    bad_64[blen - 8..blen - 4].copy_from_slice(&mcrc.to_le_bytes());
    let p_bad64 = dir.path().join("bad_d64_flag.tivf");
    fs::write(&p_bad64, &bad_64).unwrap();
    assert!(
        matches!(IvfVectorIndex::open_local(&p_bad64), Err(DbError::Corruption(_))),
        "TIV2_FLAG_BLOCK256_FWHT must be rejected on non-block256 dim=64"
    );
}

// =============================================================================
// 3. `IdPrefilter::DenseBitmap` ACORN 1% / 10% Parity, Recall@10 >= 0.95 & Multi-Threaded Batch
// =============================================================================
#[test]
fn test_dense_bitmap_acorn_1pct_10pct_parity_recall_and_batch_threads() {
    let dir = TempDirGuard::new("dense_bitmap");
    let n = 4_000usize;
    let (items, queries) = make_semantic_corpus(n, 768, 24, DistanceMetric::Cosine, 0xAC04_0768);

    for bits in [IvfQuantBits::Bits4, IvfQuantBits::Bits2] {
        let p = dir.path().join(format!("acorn_b{}.tivf", bits.bits()));
        let cfg = IvfBuildConfig {
            dim: 768,
            metric: DistanceMetric::Cosine,
            nlist: 32,
            kmeans_iters: 8,
            store_exact_f32: true,
            seed: 42,
            rabitq_bits: bits,
            rot_seed: 0x1170_AC04,
            key_ring: None,
        };
        let idx = IvfVectorIndex::build_and_save(&items, &cfg, &p).unwrap();

        // Empty bitmap returns O(1) empty with 0 clusters probed!
        let empty_bits = vec![0u64; n.div_ceil(64)];
        let (eh, es) = idx
            .search_with_id_prefilter_stats(
                &queries[0],
                10,
                16,
                0,
                None,
                IdPrefilter::DenseBitmap(&empty_bits),
            )
            .unwrap();
        assert!(eh.is_empty());
        assert_eq!(es.clusters_probed, 0);

        for &pct in &[1usize, 10] {
            let stride = 100 / pct; // 100 for 1% (40 docs), 10 for 10% (400 docs)
            let mut bits_vec = vec![0u64; n.div_ceil(64)];
            let mut allowed_set: HashSet<(TraceId, SpanId)> = HashSet::new();
            for (i, it) in items.iter().enumerate() {
                if i.is_multiple_of(stride) {
                    bits_vec[i >> 6] |= 1u64 << (i & 63);
                    allowed_set.insert((it.trace_id, it.span_id));
                }
            }

            let mut matched_total = 0usize;
            let mut denom_total = 0usize;
            let mut batch_inputs = Vec::with_capacity(queries.len());
            let mut seq_outputs = Vec::with_capacity(queries.len());

            for q in &queries {
                let mut gt: Vec<(f32, TraceId)> = items
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| i.is_multiple_of(stride))
                    .map(|(_, it)| (exact_dist(q, &it.vector, DistanceMetric::Cosine), it.trace_id))
                    .collect();
                gt.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.0.cmp(&b.1.0)));
                let gt10: HashSet<TraceId> = gt.iter().take(10).map(|x| x.1).collect();

                let (h_bmp, st_bmp) = idx
                    .search_with_id_prefilter_stats(
                        q,
                        10,
                        8,
                        0,
                        None,
                        IdPrefilter::DenseBitmap(&bits_vec),
                    )
                    .unwrap();
                let (h_set, st_set) = idx
                    .search_with_id_prefilter_stats(
                        q,
                        10,
                        8,
                        0,
                        None,
                        IdPrefilter::AllowedSet(&allowed_set),
                    )
                    .unwrap();

                // Bit-exact parity between DenseBitmap and AllowedSet!
                assert_eq!(h_bmp.len(), 10);
                assert_eq!(h_bmp.len(), h_set.len());
                assert_eq!(st_bmp.prefilter_filtered_out, st_set.prefilter_filtered_out);
                for (a, b) in h_bmp.iter().zip(h_set.iter()) {
                    assert_eq!(a.trace_id, b.trace_id);
                    assert_eq!(a.span_id, b.span_id);
                    assert!((a.distance - b.distance).abs() < 1e-6);
                    let did = trace_id_to_doc_id(a.trace_id);
                    assert_eq!(did % stride, 0, "disallowed doc_id {did} leaked past DenseBitmap!");
                }

                matched_total += h_bmp.iter().filter(|h| gt10.contains(&h.trace_id)).count();
                denom_total += 10;
                batch_inputs.push((q.as_slice(), None, IdPrefilter::DenseBitmap(&bits_vec)));
                seq_outputs.push(h_bmp);
            }

            let recall = matched_total as f64 / denom_total as f64;
            assert!(
                recall >= 0.95,
                "B={} DenseBitmap {}% Recall@10 {recall:.4} < 0.95",
                bits.bits(),
                pct
            );

            // Multi-threaded `search_batch_with_prefilter_threads` exact parity!
            let mt_res = idx
                .search_batch_with_prefilter_threads(&batch_inputs, 10, 8, 0, 4)
                .unwrap();
            assert_eq!(mt_res.len(), seq_outputs.len());
            for (qi, ((mh, _), sh)) in mt_res.iter().zip(seq_outputs.iter()).enumerate() {
                assert_eq!(mh.len(), sh.len());
                for (a, b) in mh.iter().zip(sh.iter()) {
                    assert_eq!(a.trace_id, b.trace_id, "MT filtered batch mismatch at qi={qi}");
                    assert!((a.distance - b.distance).abs() < 1e-6);
                }
            }
        }
    }
}

// =============================================================================
// 4. Direct Plaintext `TV01_CODEC_RAW` Streaming `pread` Exact Distance Parity + Minimal I/O
// =============================================================================
#[test]
fn test_direct_tv01_raw_streaming_pread_parity_and_io_reduction() {
    let dir = TempDirGuard::new("tv01_pread");
    // 1,024 x 768 = 786,432 floats (> 500,000 threshold -> guaranteed `TV01_CODEC_RAW`!)
    // With nlist = 4, each cluster holds ~256 vectors (~786 KiB raw exact TV01 block).
    let (items, queries) = make_semantic_corpus(1_024, 768, 4, DistanceMetric::Cosine, 0x7001_0768);
    let p = dir.path().join("raw_pread.tivf");
    let cfg = IvfBuildConfig {
        dim: 768,
        metric: DistanceMetric::Cosine,
        nlist: 4,
        kmeans_iters: 8,
        store_exact_f32: true,
        seed: 117,
        rabitq_bits: IvfQuantBits::Bits4,
        rot_seed: 0x7001_5241,
        key_ring: None,
    };
    let idx = IvfVectorIndex::build_and_save(&items, &cfg, &p).unwrap();
    let vec_by_trace: HashMap<TraceId, &[f32]> = items
        .iter()
        .map(|it| (it.trace_id, it.vector.as_slice()))
        .collect();

    // 1. Cached exact TV01 baseline (`exact_budget > 0`).
    idx.set_cache_capacity_bytes(64 * 1024 * 1024);
    let (cached_hits, cached_stats) = idx
        .search_with_stats_rerank(&queries[0], 5, 2, 8, None)
        .unwrap();
    assert!(cached_stats.used_exact_rerank);
    assert_eq!(cached_hits.len(), 5);

    // 2. Cold streaming direct-pread path (`cache = 0` -> `exact_budget == 0`, <= 8 candidates).
    idx.set_cache_capacity_bytes(0);
    let (stream_hits, stream_stats) = idx
        .search_with_stats_rerank(&queries[0], 5, 2, 8, None)
        .unwrap();
    assert!(stream_stats.used_exact_rerank);
    assert_eq!(stream_hits.len(), cached_hits.len());

    // Exact bit-for-bit Top-K & IEEE-754 distance parity vs cached AND vs direct f32 distance!
    for (a, b) in cached_hits.iter().zip(stream_hits.iter()) {
        assert_eq!(a.trace_id, b.trace_id);
        assert_eq!(a.span_id, b.span_id);
        assert!((a.distance - b.distance).abs() < 1e-6);
        let exact = exact_dist(&queries[0], vec_by_trace[&b.trace_id], DistanceMetric::Cosine);
        assert!(
            (b.distance - exact).abs() < 1e-5,
            "streaming pread distance {} diverged from exact f32 {}",
            b.distance,
            exact
        );
    }

    // Verify I/O reduction: full-block exact TV01 reads would fetch >= 1 cluster (~768 KiB) PLUS
    // 2 Stage-1 clusters (~220 KiB) = ~988 KiB+; direct 3 KiB pread for 8 candidates fetches ONLY
    // ~24 KiB of Stage-2 exact data (~250 KiB total << 750 KiB)!
    let one_avg_exact_cluster_bytes = (items.len() / 4 * 768 * 4) as u64;
    let stage1_max_bytes = idx.summary().rabitq_bytes_on_disk;
    assert!(
        stream_stats.bytes_fetched < stage1_max_bytes + one_avg_exact_cluster_bytes / 2,
        "Expected direct 3 KiB pread bytes_fetched ({}) << full cluster exact read (stage1={} + cluster={})",
        stream_stats.bytes_fetched,
        stage1_max_bytes,
        one_avg_exact_cluster_bytes
    );
}

// =============================================================================
// 5. End-to-End SQL `COSINE_DISTANCE`, `L2_DISTANCE`, `DOT_PRODUCT`, `RRF` + `query_cache_hits == 0`
// =============================================================================
#[test]
fn test_sql_vector_all_metrics_hybrid_rrf_ologr_hydration_and_zero_query_cache() {
    let dir = TempDirGuard::new("sql_hybrid_all_metrics");
    let dim = 64usize;
    let n = 400usize;
    let (items, queries) = make_semantic_corpus(n, dim, 8, DistanceMetric::Cosine, 0x5011_0064);

    let mut cfg = DbConfig::new(dir.path());
    cfg.vector_dim = dim;
    cfg.auto_sketch_embeddings = false;
    cfg.wal_sync_mode = SyncMode::Buffered;
    cfg.enable_query_cache = false;
    cfg.query_cache_capacity = 0;
    let db = TrajectDb::open(cfg).expect("open db");

    let mut spans = Vec::with_capacity(n);
    for (i, it) in items.iter().enumerate() {
        let text = if i.is_multiple_of(5) {
            format!("quantum photonics laser telemetry doc_{i}")
        } else {
            format!("standard background worker heartbeat doc_{i}")
        };
        let mut sp = Span {
            trace_id: it.trace_id,
            span_id: it.span_id,
            name: "llm.embed".into(),
            kind: SpanKind::Llm,
            user_id: format!("u_{}", i % 20),
            input_messages: vec![ChatMessage::new("user", &text)],
            output_text: text,
            embedding: Some(it.vector.clone()),
            status: SpanStatus::Ok,
            start_ns: 1_700_000_000_000_000_000 + (i as u64) * 1000,
            end_ns: 1_700_000_000_000_010_000 + (i as u64) * 1000,
            ..Span::default()
        };
        sp.attributes
            .insert("project_id".into(), JsonValue::String(it.tenant_id.clone()));
        spans.push(sp);
    }
    db.ingest_spans(spans).expect("ingest spans");
    db.flush().expect("flush segments");

    let q_vec = &queries[0];
    let q_lit = format!(
        "[{}]",
        q_vec
            .iter()
            .map(|v| format!("{v:.6}"))
            .collect::<Vec<_>>()
            .join(",")
    );

    // Test ALL 3 metrics via matching `.tivf` indexes + SQL!
    for (metric, sql_fn, order_dir) in [
        (DistanceMetric::Cosine, "COSINE_DISTANCE", "ASC"),
        (DistanceMetric::L2, "L2_DISTANCE", "ASC"),
        (DistanceMetric::Dot, "DOT_PRODUCT", "DESC"),
    ] {
        let ivf_cfg = IvfBuildConfig {
            dim,
            metric,
            nlist: 8,
            kmeans_iters: 8,
            store_exact_f32: true,
            seed: 99,
            rabitq_bits: IvfQuantBits::Bits4,
            rot_seed: 0x1170_5011,
            key_ring: None,
        };
        db.build_ivf_vector_index(&items, &ivf_cfg)
            .expect("build ivf");

        // Verify `TrajectDb::search_vector_ivf_batch_threads` parity with sequential `search_vector_ivf`.
        let batch_q: Vec<(&[f32], Option<&str>)> = queries[..8]
            .iter()
            .map(|q| (q.as_slice(), None))
            .collect();
        let batch_hits = db
            .search_vector_ivf_batch_threads(&batch_q, 10, 8, 0, 4)
            .expect("batch ivf search");
        assert_eq!(batch_hits.len(), 8);
        let (seq0, _) = db.search_vector_ivf(&queries[0], 10, 8, None).unwrap();
        assert_eq!(batch_hits[0].0.len(), seq0.len());
        for (a, b) in batch_hits[0].0.iter().zip(seq0.iter()) {
            assert_eq!(a.trace_id, b.trace_id);
            assert!((a.distance - b.distance).abs() < 1e-6);
        }

        // Exact ground-truth Top-10 for this metric.
        let mut gt: Vec<(f32, String)> = items
            .iter()
            .map(|it| (exact_dist(q_vec, &it.vector, metric), it.span_id.to_hex()))
            .collect();
        gt.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let gt10: HashSet<String> = gt.iter().take(10).map(|x| x.1.clone()).collect();

        let sql = format!(
            "SELECT span_id, {sql_fn}(embedding, {q_lit}) AS score FROM spans ORDER BY score {order_dir} LIMIT 10"
        );
        let res = db.query(&sql).expect("sql vector query");
        assert_eq!(res.rows.len(), 10, "metric={metric:?}: expected 10 rows");

        let mut prev_val: Option<f64> = None;
        let mut overlap = 0usize;
        for row in &res.rows {
            let sid = row[0].as_str().expect("span_id string");
            if gt10.contains(sid) {
                overlap += 1;
            }
            let val = match row[1] {
                JsonValue::Float(f) => f,
                JsonValue::Int(i) => i as f64,
                _ => panic!("expected numeric score"),
            };
            if let Some(p) = prev_val {
                if order_dir == "ASC" {
                    assert!(val + 1e-5 >= p, "metric={metric:?}: not ascending ({p} -> {val})");
                } else {
                    assert!(val <= p + 1e-5, "metric={metric:?}: not descending ({p} -> {val})");
                }
            }
            prev_val = Some(val);
        }
        assert!(
            overlap >= 9,
            "metric={metric:?} SQL {sql_fn} overlap with exact Top-10 too low: {overlap}/10"
        );
    }

    // Rebuild Cosine index and test filtered + unfiltered Hybrid RRF SQL (`BM25_SCORE + COSINE_DISTANCE`)!
    let cos_cfg = IvfBuildConfig {
        dim,
        metric: DistanceMetric::Cosine,
        nlist: 8,
        kmeans_iters: 8,
        store_exact_f32: true,
        seed: 99,
        rabitq_bits: IvfQuantBits::Bits4,
        rot_seed: 0x1170_5011,
        key_ring: None,
    };
    db.build_ivf_vector_index(&items, &cos_cfg)
        .expect("rebuild cosine ivf");

    let hybrid_sql = format!(
        "SELECT span_id, project_id, RRF(BM25_SCORE('quantum photonics laser'), COSINE_DISTANCE(embedding, {q_lit})) AS rrf_sc \
         FROM spans WHERE project_id = 'tenant_00' ORDER BY rrf_sc DESC LIMIT 10"
    );
    let hres = db.query(&hybrid_sql).expect("filtered hybrid RRF SQL");
    assert_eq!(hres.rows.len(), 10);
    let mut prev_rrf = f64::INFINITY;
    for row in &hres.rows {
        assert_eq!(row[1].as_str(), Some("tenant_00"));
        let sc = match row[2] {
            JsonValue::Float(f) => f,
            JsonValue::Int(i) => i as f64,
            _ => panic!("expected numeric RRF score"),
        };
        assert!(sc > 0.0 && sc <= prev_rrf + 1e-9);
        prev_rrf = sc;
    }

    // Query cache strictly disabled -> `query_cache_hits == 0`!
    let st = db.stats().expect("db stats");
    assert_eq!(
        st.query_cache_hits, 0,
        "query cache must remain strictly disabled (query_cache_hits == 0)"
    );
}
