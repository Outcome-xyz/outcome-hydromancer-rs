use super::*;

#[test]
fn call_result_labels_are_pinned() {
    let all = [
        (CallResult::Success, "success"),
        (CallResult::Error, "error"),
        (CallResult::Timeout, "timeout"),
        (CallResult::RateLimited, "rate_limited"),
    ];
    for (result, label) in all {
        assert_eq!(result.as_str(), label);
    }
}

#[test]
fn the_default_observer_ignores_everything() {
    let observer = NoopObserver;
    observer.call(&Call::new(
        "outcomeVenuesOverview",
        CallResult::Success,
        Duration::ZERO,
    ));
    observer.failure("outcomeVenuesOverview", &std::io::Error::other("down"));
}
