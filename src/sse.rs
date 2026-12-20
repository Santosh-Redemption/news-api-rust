use std::collections::HashSet;

use serde_json::Value;
use tokio::sync::broadcast;

use crate::error::ApiError;

const HUB_CAPACITY: usize = 256;

/// In-memory event fanned out from PostgreSQL `LISTEN news_events` to active SSE subscribers.
#[derive(Debug, Clone)]
pub struct SseOutboxEvent {
    pub seq: i64,
    pub event_type: String,
    pub district_id: Option<String>,
    pub affected_dates: Vec<String>,
    pub payload_json: String,
}

/// Broadcast pub/sub hub fanning out `realtime_outbox` events to connected SSE clients.
#[derive(Clone)]
pub struct SseHub {
    tx: broadcast::Sender<SseOutboxEvent>,
}

impl SseHub {
    /// Create a new SSE hub backed by a bounded broadcast channel of capacity 256.
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(HUB_CAPACITY);
        Self { tx }
    }

    /// Subscribe to live outbox events published after this call.
    pub fn subscribe(&self) -> broadcast::Receiver<SseOutboxEvent> {
        self.tx.subscribe()
    }

    /// Broadcast an outbox event to all active SSE subscribers without blocking.
    ///
    /// Returns immediately and ignores `SendError` when no receivers are connected.
    pub fn publish(&self, event: SseOutboxEvent) {
        let _ = self.tx.send(event);
    }

    /// Return the number of currently active subscribers.
    pub fn receiver_count(&self) -> usize {
        self.tx.receiver_count()
    }
}

impl Default for SseHub {
    fn default() -> Self {
        Self::new()
    }
}

/// Parsed SSE channel subscription flags and district filters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelSubscription {
    pub has_breaking: bool,
    pub districts: HashSet<String>,
    pub has_alerts_high: bool,
    pub has_alerts_all: bool,
    pub has_events_developing: bool,
}

impl ChannelSubscription {
    fn default_breaking() -> Self {
        Self {
            has_breaking: true,
            districts: HashSet::new(),
            has_alerts_high: false,
            has_alerts_all: false,
            has_events_developing: false,
        }
    }
}

/// Safely parse the numeric seq prefix from `Last-Event-ID` (e.g. `"42"` or `"1795660200-1"`).
pub fn parse_last_event_id(raw: Option<&str>) -> Option<i64> {
    let text = raw?.trim();
    if text.is_empty() {
        return None;
    }
    let prefix = text.split('-').next()?;
    if !prefix.is_empty() && prefix.bytes().all(|b| b.is_ascii_digit()) {
        prefix.parse::<i64>().ok()
    } else {
        None
    }
}

/// Parse comma-separated SSE channel tokens into news/district, developing event, and alert flags.
///
/// Empty input defaults to `news:breaking`. Unsupported tokens return `400 INVALID_PARAMETER`.
pub fn parse_channels(raw: &str) -> Result<ChannelSubscription, ApiError> {
    let tokens: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|tok| !tok.is_empty())
        .collect();

    if tokens.is_empty() {
        return Ok(ChannelSubscription::default_breaking());
    }

    let mut has_breaking = false;
    let mut districts = HashSet::new();
    let mut has_alerts_high = false;
    let mut has_alerts_all = false;
    let mut has_events_developing = false;

    for tok in tokens {
        if tok == "news:breaking" {
            has_breaking = true;
        } else if tok == "events:developing" {
            has_events_developing = true;
        } else if let Some(district) = tok.strip_prefix("district:")
            && !district.is_empty()
        {
            districts.insert(district.to_owned());
        } else if tok == "alerts:high" {
            has_alerts_high = true;
        } else if tok == "alerts:all" {
            has_alerts_all = true;
        } else {
            return Err(ApiError::invalid_parameter(format!(
                "Unsupported SSE channel '{tok}'."
            )));
        }
    }

    Ok(ChannelSubscription {
        has_breaking,
        districts,
        has_alerts_high,
        has_alerts_all,
        has_events_developing,
    })
}

fn extract_is_high_priority(payload_json: &str) -> bool {
    let Ok(parsed) = serde_json::from_str::<Value>(payload_json) else {
        return false;
    };
    parsed
        .as_object()
        .and_then(|obj| obj.get("is_high_priority"))
        .and_then(Value::as_bool)
        == Some(true)
}

/// Match an outbox or live SSE event strictly against subscribed channels.
pub fn matches_channel(
    event_type: &str,
    district_id: Option<&str>,
    payload_json: &str,
    subs: &ChannelSubscription,
) -> bool {
    match event_type {
        "cluster_upserted" | "national_cluster_upserted" | "cluster_removed" => {
            subs.has_breaking || district_id.is_some_and(|did| subs.districts.contains(did))
        }
        "developing_event_upserted" | "developing_event_retired" => {
            subs.has_breaking || subs.has_events_developing
        }
        "alert_expired" => subs.has_alerts_all || subs.has_alerts_high,
        "alert_upserted" => {
            if subs.has_alerts_all {
                true
            } else if subs.has_alerts_high {
                extract_is_high_priority(payload_json)
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Format an outbox event into a standard SSE wire frame matching Python `stream.py`.
pub fn format_sse_frame(seq: i64, event_type: &str, payload_json: &str) -> String {
    format!("id: {seq}\nevent: {event_type}\ndata: {payload_json}\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subs_for(raw: &str) -> ChannelSubscription {
        parse_channels(raw).expect("valid channels")
    }

    #[test]
    fn parse_last_event_id_variants() {
        assert_eq!(parse_last_event_id(None), None);
        assert_eq!(parse_last_event_id(Some("")), None);
        assert_eq!(parse_last_event_id(Some("   ")), None);
        assert_eq!(parse_last_event_id(Some("0")), Some(0));
        assert_eq!(parse_last_event_id(Some("42")), Some(42));
        assert_eq!(parse_last_event_id(Some("  123  ")), Some(123));
        assert_eq!(parse_last_event_id(Some("1795660200-1")), Some(1795660200));
        assert_eq!(parse_last_event_id(Some("1795660200-foo")), Some(1795660200));
        assert_eq!(parse_last_event_id(Some("-1")), None);
        assert_eq!(parse_last_event_id(Some("abc")), None);
        assert_eq!(parse_last_event_id(Some("abc-1")), None);
        assert_eq!(
            parse_last_event_id(Some("99999999999999999999999999")),
            None
        );
    }

    #[test]
    fn parse_channels_defaults_and_valid_combos() {
        assert_eq!(
            parse_channels("").unwrap(),
            ChannelSubscription::default_breaking()
        );
        assert_eq!(
            parse_channels(" ,  , ").unwrap(),
            ChannelSubscription::default_breaking()
        );

        let combo = parse_channels(
            "news:breaking, events:developing, district:dhaka, district:sylhet, alerts:high, alerts:all",
        )
        .unwrap();
        assert!(combo.has_breaking);
        assert!(combo.has_events_developing);
        assert!(combo.has_alerts_high);
        assert!(combo.has_alerts_all);
        assert_eq!(
            combo.districts,
            HashSet::from(["dhaka".to_string(), "sylhet".to_string()])
        );
    }

    #[test]
    fn parse_channels_rejects_invalid_tokens() {
        for bad in ["unknown", "district:", "news:all", "alerts:low", "news:breaking,foo:bar"] {
            let err = parse_channels(bad).expect_err("should reject invalid channel");
            assert_eq!(err.code, "INVALID_PARAMETER");
            assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);
        }
    }

    #[test]
    fn matches_channel_all_seven_event_types() {
        let breaking = subs_for("news:breaking");
        let district = subs_for("district:dhaka");
        let developing = subs_for("events:developing");
        let alerts_high = subs_for("alerts:high");
        let alerts_all = subs_for("alerts:all");

        // 1-3: cluster_upserted, national_cluster_upserted, cluster_removed
        for ev in [
            "cluster_upserted",
            "national_cluster_upserted",
            "cluster_removed",
        ] {
            assert!(matches_channel(ev, None, "{}", &breaking));
            assert!(matches_channel(ev, Some("dhaka"), "{}", &district));
            assert!(!matches_channel(ev, Some("sylhet"), "{}", &district));
            assert!(!matches_channel(ev, None, "{}", &district));
            assert!(!matches_channel(ev, Some("dhaka"), "{}", &developing));
            assert!(!matches_channel(ev, Some("dhaka"), "{}", &alerts_all));
            assert!(!matches_channel(ev, Some("dhaka"), "{}", &alerts_high));
        }

        // 4-5: developing_event_upserted, developing_event_retired
        for ev in ["developing_event_upserted", "developing_event_retired"] {
            assert!(matches_channel(ev, Some("dhaka"), "{}", &breaking));
            assert!(matches_channel(ev, None, "{}", &developing));
            assert!(!matches_channel(ev, Some("dhaka"), "{}", &district));
            assert!(!matches_channel(ev, None, "{}", &alerts_all));
            assert!(!matches_channel(ev, None, "{}", &alerts_high));
        }

        // 6: alert_expired
        assert!(matches_channel("alert_expired", None, "{}", &alerts_all));
        assert!(matches_channel("alert_expired", None, "{}", &alerts_high));
        assert!(!matches_channel("alert_expired", Some("dhaka"), "{}", &breaking));
        assert!(!matches_channel("alert_expired", Some("dhaka"), "{}", &district));
        assert!(!matches_channel("alert_expired", None, "{}", &developing));

        // 7: alert_upserted
        let high_payload = r#"{"is_high_priority":true}"#;
        let low_payload = r#"{"is_high_priority":false}"#;
        let string_true = r#"{"is_high_priority":"true"}"#;
        let missing_flag = r#"{"id":"a1"}"#;
        let invalid_json = "not-json";

        assert!(matches_channel("alert_upserted", None, low_payload, &alerts_all));
        assert!(matches_channel("alert_upserted", None, high_payload, &alerts_all));
        assert!(matches_channel("alert_upserted", None, high_payload, &alerts_high));
        assert!(!matches_channel("alert_upserted", None, low_payload, &alerts_high));
        assert!(!matches_channel("alert_upserted", None, string_true, &alerts_high));
        assert!(!matches_channel("alert_upserted", None, missing_flag, &alerts_high));
        assert!(!matches_channel("alert_upserted", None, invalid_json, &alerts_high));
        assert!(!matches_channel("alert_upserted", Some("dhaka"), high_payload, &breaking));
        assert!(!matches_channel("alert_upserted", Some("dhaka"), high_payload, &district));
        assert!(!matches_channel("alert_upserted", None, high_payload, &developing));

        // Unknown event type never matches.
        assert!(!matches_channel("unknown_event", Some("dhaka"), high_payload, &breaking));
        assert!(!matches_channel("unknown_event", Some("dhaka"), high_payload, &alerts_all));
    }

    #[test]
    fn hub_publish_without_receivers_and_fanout() {
        let hub = SseHub::new();
        let event = SseOutboxEvent {
            seq: 1,
            event_type: "cluster_upserted".to_string(),
            district_id: Some("dhaka".to_string()),
            affected_dates: vec!["2026-12-20".to_string()],
            payload_json: r#"{"id":"c1"}"#.to_string(),
        };

        // Must not panic or block with zero subscribers.
        hub.publish(event.clone());

        let mut rx1 = hub.subscribe();
        let mut rx2 = hub.subscribe();
        hub.publish(event);

        let r1 = rx1.try_recv().expect("rx1 receives event");
        let r2 = rx2.try_recv().expect("rx2 receives event");
        assert_eq!(r1.seq, 1);
        assert_eq!(r2.event_type, "cluster_upserted");
    }

    #[test]
    fn format_sse_frame_exact_wire_format() {
        assert_eq!(
            format_sse_frame(42, "cluster_upserted", r#"{"id":"1"}"#),
            "id: 42\nevent: cluster_upserted\ndata: {\"id\":\"1\"}\n\n"
        );
    }
}
