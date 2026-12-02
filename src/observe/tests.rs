use super::*;

#[test]
fn call_result_wire_form_is_pinned() {
    let all = [
        (CallResult::Success, "success"),
        (CallResult::Error, "error"),
        (CallResult::Timeout, "timeout"),
        (CallResult::RateLimited, "rate_limited"),
    ];
    for (result, wire) in all {
        assert_eq!(result.as_str(), wire);
        assert_eq!(CallResult::parse(wire), Some(result));
    }
    assert_eq!(CallResult::parse("ok"), None);
}

#[test]
fn the_default_observer_ignores_everything() {
    let observer = NoopObserver;
    observer.call("info", CallResult::Success, std::time::Duration::ZERO);
    observer.failure("info", &std::io::Error::other("down"));
}
