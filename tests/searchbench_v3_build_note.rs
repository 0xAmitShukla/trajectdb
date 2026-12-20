//! The V3 SearchBench scorecard and its JSON say the run came from an unrecorded earlier commit
//! and name the bulk-prefetch threshold of `LocalDocLenCache::prefetch_tiles` in current code.
//! Until a re-run records its commit, that note must stay, and the threshold it names must equal
//! the one in `src/storage/ct_text_index.rs`.

use std::fs;

fn read(path: &str) -> String {
    fs::read_to_string(path).unwrap_or_else(|e| panic!("read {path}: {e}"))
}

/// The `self.miss_fetches >= N` threshold inside `LocalDocLenCache::prefetch_tiles`.
fn current_prefetch_threshold(source: &str) -> u32 {
    let (_, body) = source
        .split_once("fn prefetch_tiles(")
        .expect("src/storage/ct_text_index.rs no longer has LocalDocLenCache::prefetch_tiles");
    let (_, rest) = body
        .split_once("self.miss_fetches >= ")
        .expect("prefetch_tiles no longer compares miss_fetches with a threshold");
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits
        .parse()
        .unwrap_or_else(|e| panic!("miss_fetches threshold {digits:?} is not a number: {e}"))
}

#[test]
fn searchbench_v3_build_note_names_the_current_prefetch_threshold() {
    let n = current_prefetch_threshold(&read("src/storage/ct_text_index.rs"));

    let card = read("benchmarks/searchbench/SCORECARD_1B_GCP_V3_FINAL.md");
    let note = card
        .lines()
        .find(|l| l.contains("**Build note:**"))
        .expect("the V3 scorecard must keep its build note");
    assert!(
        note.contains("unrecorded earlier commit"),
        "the build note must say the run came from an unrecorded commit: {note}"
    );
    assert!(
        note.contains(&format!("`miss_fetches >= {n}`")),
        "the build note must name the current threshold miss_fetches >= {n}: {note}"
    );
    assert!(
        card.contains(&format!("Current code switches to bulk prefetch at `miss_fetches >= {n}`")),
        "the V3 scorecard's root-cause section must name the current threshold miss_fetches >= {n}"
    );

    let json = read("benchmarks/searchbench/gcp_1b_gcs_v3_c4a_standard_16.json");
    let line = json
        .lines()
        .find(|l| l.contains("\"benchmark_build_note\""))
        .expect("the V3 JSON must keep benchmark_build_note");
    assert!(
        line.contains("unrecorded earlier commit"),
        "benchmark_build_note must say the run came from an unrecorded commit: {line}"
    );
    assert!(
        line.contains(&format!("miss_fetches >= {n} in src/storage/ct_text_index.rs")),
        "benchmark_build_note must name the current threshold miss_fetches >= {n}: {line}"
    );
}
