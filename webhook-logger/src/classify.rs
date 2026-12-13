pub const NON_WEBHOOK: &str = "(non-webhook)";
const ROUTE_PREFIX: &str = "/webhooks/";

/// Mirrors the Python logger: only paths under `/webhooks/` are webhook
/// routes; everything else (bot probes, /health, ...) is `(non-webhook)`.
pub fn route_for_path(path: &str) -> String {
    match path.strip_prefix(ROUTE_PREFIX) {
        Some(rest) => {
            let route = rest.trim_matches('/');
            if route.is_empty() {
                "(root)".to_string()
            } else {
                route.to_string()
            }
        }
        None => NON_WEBHOOK.to_string(),
    }
}

/// Same outcome buckets as the Python logger. 200/202 are both "accepted"
/// (Hermes returns 200 for an idempotent duplicate; that lives in is_duplicate).
pub fn classify(status: u16) -> &'static str {
    match status {
        200 | 202 => "accepted",
        404 => "rejected",
        429 => "rate_limited",
        500..=599 => "upstream_error",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_routes() {
        assert_eq!(route_for_path("/webhooks/github"), "github");
        assert_eq!(route_for_path("/webhooks/supabase/"), "supabase");
        assert_eq!(route_for_path("/webhooks/a/b"), "a/b");
        assert_eq!(route_for_path("/webhooks/"), "(root)");
        assert_eq!(route_for_path("/webhooks"), NON_WEBHOOK);
        assert_eq!(route_for_path("/health"), NON_WEBHOOK);
        assert_eq!(route_for_path("/.env"), NON_WEBHOOK);
    }

    #[test]
    fn maps_outcomes() {
        assert_eq!(classify(200), "accepted");
        assert_eq!(classify(202), "accepted");
        assert_eq!(classify(404), "rejected");
        assert_eq!(classify(429), "rate_limited");
        assert_eq!(classify(500), "upstream_error");
        assert_eq!(classify(502), "upstream_error");
        assert_eq!(classify(400), "other");
        assert_eq!(classify(301), "other");
        assert_eq!(classify(0), "other");
    }
}
