use reqwest::header::HeaderValue;

use super::*;

const NO_JITTER: RateLimitRetry = RateLimitRetry {
    max_retries: 3,
    budget: Duration::from_secs(90),
    max_jitter: Duration::ZERO,
};

fn failure(status: u16, headers: &[(&'static str, &'static str)], body: &str) -> HttpFailure {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.insert(*name, HeaderValue::from_static(value));
    }
    HttpFailure::new(StatusCode::from_u16(status).unwrap(), &map, body)
}

#[test]
fn retry_after_header_wins_over_the_body() {
    let limited = failure(429, &[("retry-after", "7")], r#"{"retryAfterSecs":12}"#);
    assert_eq!(
        NO_JITTER.delay(&limited, 0, Duration::ZERO),
        Some(Duration::from_secs(7))
    );
}

#[test]
fn body_retry_after_is_used_without_the_header() {
    let limited = failure(429, &[], r#"{"retryAfterSecs":12,"correlationId":"AB12"}"#);
    assert_eq!(
        NO_JITTER.delay(&limited, 0, Duration::ZERO),
        Some(Duration::from_secs(12))
    );
    assert_eq!(limited.correlation_id.as_deref(), Some("AB12"));
}

#[test]
fn without_guidance_backoff_doubles_from_one_second_to_thirty() {
    let limited = failure(429, &[], "rate limit exceeded");
    let wide = RateLimitRetry {
        max_retries: 10,
        ..NO_JITTER
    };
    let delays: Vec<_> = (0..7)
        .map(|retries| wide.delay(&limited, retries, Duration::ZERO).unwrap())
        .map(|delay| delay.as_secs())
        .collect();
    assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30]);
}

#[test]
fn jitter_is_positive_and_bounded() {
    let limited = failure(429, &[("retry-after", "2")], "");
    let delay = RateLimitRetry::default()
        .delay(&limited, 0, Duration::ZERO)
        .unwrap();
    assert!(delay >= Duration::from_secs(2) && delay < Duration::from_secs(3));
}

#[test]
fn only_429_is_retried() {
    for status in [400, 401, 500, 502, 503] {
        let failed = failure(status, &[("retry-after", "1")], "");
        assert_eq!(
            NO_JITTER.delay(&failed, 0, Duration::ZERO),
            None,
            "{status}"
        );
    }
}

#[test]
fn none_never_retries() {
    let limited = failure(429, &[("retry-after", "0")], "");
    assert_eq!(
        RateLimitRetry::none().delay(&limited, 0, Duration::ZERO),
        None
    );
}

#[test]
fn retries_stop_at_the_maximum_and_the_budget() {
    let limited = failure(429, &[("retry-after", "10")], "");
    assert_eq!(NO_JITTER.delay(&limited, 3, Duration::ZERO), None);
    assert_eq!(NO_JITTER.delay(&limited, 0, Duration::from_secs(81)), None);
    assert!(
        NO_JITTER
            .delay(&limited, 0, Duration::from_secs(80))
            .is_some()
    );
}

#[test]
fn error_names_status_correlation_and_body() {
    let limited = failure(
        429,
        &[],
        r#"{"error":"Rate limit exceeded","correlationId":"AB12"}"#,
    );
    let text = limited.into_error().to_string();
    assert!(text.contains("429"), "{text}");
    assert!(text.contains("correlation AB12"), "{text}");
    assert!(text.contains("Rate limit exceeded"), "{text}");
}
