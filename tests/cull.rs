use jupygate::gateway::validate_cull_idle;
use jupygate::{cull_cutoff, should_cull};

#[test]
fn cull_idle_precedence_and_guards() {
    assert_eq!((validate_cull_idle(None), validate_cull_idle(Some(0.0)), validate_cull_idle(Some(60.0))), (Ok(None), Ok(None), Ok(Some(60.0))));
    for bad in [-1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] { assert!(validate_cull_idle(Some(bad)).is_err()); }

    let t = 10_000.0;
    assert_eq!(cull_cutoff(t, 0.0, None), None);
    assert_eq!(cull_cutoff(t, 0.0, Some(0.0)), None);
    assert_eq!(cull_cutoff(t, 0.0, Some(1800.0)), Some(t - 1800.0));
    assert_eq!(cull_cutoff(t, 3600.0, Some(1800.0)), Some(t - 1800.0));
    assert_eq!(cull_cutoff(t, 600.0, Some(1800.0)), Some(t - 600.0));
    let cutoff = cull_cutoff(t, 0.0, Some(1800.0)).unwrap();
    assert!(should_cull(t - 1801.0, cutoff, false, false));
    assert!(!should_cull(t - 1799.0, cutoff, false, false));
    assert!(!should_cull(t - 5000.0, cutoff, true, false));
    assert!(!should_cull(t - 5000.0, cutoff, false, true));
}
