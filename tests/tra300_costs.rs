//! Regression covers the public estimator, including provider prefixes and dated model IDs.
use trajectdb::model::pricing::{estimate_cost_usd, lookup_pricing};

#[test]
fn small_openai_tiers() {
    for (name, input, cached, output) in [
        ("gpt-4.1-nano", 0.10, 0.025, 0.40),
        ("GPT-4.1-NANO-2025-04-14", 0.10, 0.025, 0.40),
        ("gpt-5-nano", 0.05, 0.005, 0.40),
        ("openai/gpt-5-nano-2025-08-07", 0.05, 0.005, 0.40),
        ("gpt-4o-mini", 0.15, 0.075, 0.60),
        ("gpt-4.1-mini", 0.15, 0.075, 0.60),
        ("gpt-5-mini", 0.15, 0.075, 0.60),
    ] {
        let price = lookup_pricing(name).unwrap();
        assert_eq!(price.input_per_million, input, "{name}");
        assert_eq!(price.cache_read_per_million, cached, "{name}");
        assert_eq!(price.output_per_million, output, "{name}");
        let cost = estimate_cost_usd(name, 1_000_000, 100_000, 0, 0, 0);
        assert!((cost - (input + 0.1 * output)).abs() < 1e-9 && cost < 3.5);
    }
    assert!(lookup_pricing("gpt-4o-nano").is_none());
    assert!(lookup_pricing("gpt-5.9-mini").is_none());
}

#[test]
fn other_tiers_unchanged() {
    for name in ["gpt-4.1", "gpt-5", "gpt-4o"] {
        assert!((estimate_cost_usd(name, 1_000_000, 100_000, 0, 0, 0) - 3.5).abs() < 1e-9);
    }
    for name in ["gpt-4.1-mini", "gpt-4o-mini", "gpt-5-mini"] {
        assert!((estimate_cost_usd(name, 1_000_000, 100_000, 0, 0, 0) - 0.21).abs() < 1e-9);
    }
    assert!(
        (estimate_cost_usd("claude-3-7-sonnet", 100_000, 10_000, 80_000, 0, 0) - 0.234).abs()
            < 1e-9
    );
}
