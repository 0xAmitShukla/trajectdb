//! TRA-24: the brand-asset generator must not publish the retracted ClickHouse cold figures.
//!
//! The published 114.06 GB ClickHouse cold size, its raw-bucket 3.03x ratio and the 4.18x
//! cold ratio built on it were retracted. The generator needs Pillow, so this check reads the
//! script source instead of running it.

const SCRIPT: &str = include_str!("../scripts/generate_brand_assets.py");

#[test]
fn brand_assets_do_not_rebuild_the_retracted_clickhouse_cold_figures() {
    for retracted in [
        // `--bench-json` fallback that rebuilt about 4.18x from the retracted 3.03x ratio.
        "or 3.03",
        // Default callout that rendered as "1.00x Smaller cold GCS footprint".
        "\"cold_size_ratio\": 1.0",
        // Default TCO "CH GCS" column: raw / 3.03 at $0.02/GB.
        "\"$66\"",
        "\"$660\"",
        "\"$6,601\"",
        "114.06",
        "4.18×",
        "4.18x",
    ] {
        assert!(
            !SCRIPT.contains(retracted),
            "scripts/generate_brand_assets.py still contains the retracted figure {retracted:?}"
        );
    }
    // The scaling curve's default ClickHouse series is the hot active-parts footprint, so its
    // legend comes from the data instead of a fixed "ClickHouse Cold GCS" label.
    assert!(
        !SCRIPT.contains("y3 + 69, \"ClickHouse Cold GCS\""),
        "the scaling-curve legend must name the ClickHouse series it plots"
    );
    assert!(
        SCRIPT.contains("\"curve_ch_label\": \"ClickHouse Hot SSD\""),
        "the default scaling curve plots ClickHouse hot sizes and must say so"
    );
}
