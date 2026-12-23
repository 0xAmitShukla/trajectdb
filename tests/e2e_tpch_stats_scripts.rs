//! Runs the TPC-H harness Python tests from the Rust suite that CI executes, because the CI
//! Python unittest steps do not discover tests under `benchmarks/` or `scripts/`:
//!
//! - `benchmarks/tpch/test_check_tpch_parity.py`: cache-drop handling, the per-query
//!   win / tie / loss / unstable verdict (the same permutation-test rule as
//!   `scripts/check_docs_site.py`, with a 5% floor), the `significance` block it writes, the Q11
//!   FRACTION check, which headline claims the verdict counts support, the opt-in DuckDB
//!   load with DECIMAL columns as DOUBLE, and the combined report's provenance block, checked
//!   against `benchmarks/schema/bench_result_v2.json`.
//! - `scripts/test_gen_tpch_tables.py`: the TPC-H table generator reproduces the committed
//!   artifacts' figures and leaves invalid queries out of counts and sums, and the hand-written
//!   `c4a-standard-16` tables on the scorecard pages equal that artifact, with the SUM rows'
//!   win counts qualified for the invalid Q11.
//! - `benchmarks/tpch/test_run_interleaved.py`: the interleaved driver alternates which engine
//!   runs first, starts a new process for every trial, drops the page cache before each one when
//!   asked, splits cold and hot samples, records the interleaving and the restarts, leaves
//!   invalid queries out of the summary sums, refuses a trial-report directory under
//!   `benchmarks/<suite>/results/`, and writes a report whose provenance block, recorded under
//!   the driver's own name, passes `benchmarks/schema/bench_result_v2.json`.
//! - `benchmarks/searchbench/test_record_provenance.py`: the SearchBench result file's
//!   provenance block, built with the TPC-H checker's helpers, passes
//!   `benchmarks/schema/bench_result_v2.json` only when the report identifies its binary and
//!   records its cold protocol and result-cache counter.
//! - `benchmarks/cluster/test_record_provenance.py`: the cluster benchmark result file's
//!   provenance block hides every non-loopback host, records the coordinator's and each shard's
//!   result-cache hits, and passes `benchmarks/schema/bench_result_v2.json` only when the client
//!   identifies its binary, every node reports the harness commit, the run is shown to be
//!   uncached and the server binary is hashed.
//!
//! All are standard library only. A missing `python3` fails the test; it is never a skip.

use std::path::PathBuf;
use std::process::Command;

fn run_unittest_file(rel: &str, required: &[&str]) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let script = root.join(rel);
    assert!(script.is_file(), "missing {}", script.display());
    let output = Command::new("python3")
        .arg("-I")
        .arg(&script)
        .arg("-v")
        .current_dir(&root)
        .output()
        .unwrap_or_else(|e| panic!("start python3 {rel}: {e}"));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{rel} failed ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    assert!(!stderr.contains("skipped="), "{rel} skipped tests:\n{stderr}");
    for name in required {
        assert!(
            stderr.lines().any(|l| l.starts_with(&format!("{name} ("))),
            "{rel} did not run {name}:\nstderr:\n{stderr}"
        );
    }
}

#[test]
fn tpch_parity_and_classifier_python_tests_pass() {
    run_unittest_file(
        "benchmarks/tpch/test_check_tpch_parity.py",
        &[
            "test_failed_drop_raises",
            "test_main_stops_before_loading_when_drop_fails",
            "test_one_percent_faster_is_a_tie",
            "test_0994x_is_a_tie_not_a_loss",
            "test_clear_win",
            "test_clear_loss",
            "test_verdict_is_the_documentation_gate_rule",
            "test_significance_block_follows_the_schema_layout",
            "test_noisy_small_difference_is_unstable",
            "test_large_difference_inside_the_noise_is_not_a_win",
            "test_too_few_samples",
            "test_q11_fraction_must_scale_with_sf",
            "test_parity_failure_and_wrong_q11_are_invalid",
            "test_undefeated_allows_ties_but_not_losses",
            "test_one_loss_blocks_undefeated",
            "test_unstable_insufficient_or_invalid_block_undefeated",
            "test_n_of_n_needs_n_significant_wins",
            "test_rejects_different_sql_cache_hits_or_missing_query",
            "test_decimal_columns_are_cast_to_double",
            "test_without_decimal_columns_parquet_types_are_kept",
            "test_load_casts_decimals_only_when_asked",
            "test_setting_is_recorded_in_the_run_config",
            "test_combined_report_records_provenance",
            "test_run_without_recorded_facts_fails_the_schema",
            "test_result_digest_ignores_row_order_only",
            "test_build_profile_comes_from_the_binaries",
            "test_every_run_must_identify_its_binary",
            "test_runs_with_different_binaries_are_not_pooled",
            "test_binary_must_be_built_from_the_harness_commit",
            "test_main_writes_the_provenance_block",
        ],
    );
}

#[test]
fn tpch_table_generator_python_tests_pass() {
    run_unittest_file(
        "scripts/test_gen_tpch_tables.py",
        &[
            "test_rows_equal_the_json",
            "test_summary_leaves_invalid_q11_out_and_says_untested",
            "test_verdicts_are_shown_and_counted",
            "test_n2d_rows_match_json_and_counts",
            "test_c4a_counts_leave_out_q11",
            "test_per_query_rows_equal_the_json",
            "test_sum_and_geomean_rows_equal_the_json_and_qualify_the_win_count",
        ],
    );
}

#[test]
fn tpch_interleaved_driver_python_tests_pass() {
    run_unittest_file(
        "benchmarks/tpch/test_run_interleaved.py",
        &[
            "test_first_engine_alternates_by_round_and_each_trial_is_a_new_process",
            "test_sql_change_between_rounds_is_rejected",
            "test_tpch_bench_command_runs_one_query_per_process",
            "test_duckdb_command_starts_this_file_as_a_worker",
            "test_query_selection",
            "test_report_is_checked_before_its_times_are_used",
            "test_duckdb_output_needs_every_try",
            "test_cold_and_hot_samples_and_verdicts",
            "test_too_few_rounds_give_no_cold_verdict",
            "test_result_change_between_rounds_fails_parity",
            "test_different_results_fail_parity",
            "test_q11_at_the_sf1_fraction_is_invalid",
            "test_statistics_record_interleaving_and_protocol_records_restarts",
            "test_tables_generator_reads_the_report",
            "test_sums_leave_out_invalid_queries_for_both_engines",
            "test_worker_times_every_try_on_one_connection",
            "test_worker_stops_when_the_cache_drop_fails",
            "test_main_writes_a_report_that_passes_the_results_schema",
            "test_trial_reports_never_go_under_a_results_directory",
        ],
    );
}

#[test]
fn searchbench_provenance_python_tests_pass() {
    run_unittest_file(
        "benchmarks/searchbench/test_record_provenance.py",
        &[
            "test_recorded_report_passes_the_schema",
            "test_unrecorded_facts_fail_the_schema",
            "test_main_writes_the_report_with_its_provenance",
        ],
    );
}

#[test]
fn cluster_provenance_python_tests_pass() {
    run_unittest_file(
        "benchmarks/cluster/test_record_provenance.py",
        &[
            "test_hosts_buckets_and_home_directories_are_hidden",
            "test_uncached_run_passes_the_schema",
            "test_runs_that_cannot_be_published_fail_the_schema",
            "test_main_writes_the_report_with_its_provenance",
        ],
    );
}
