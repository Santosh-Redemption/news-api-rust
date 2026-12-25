use std::collections::HashSet;
use std::time::Duration;

use bytes::Bytes;
use moka::future::Cache;

/// Cached pre-serialized UTF-8 JSON body paired with its quoted SHA-256 ETag.
#[derive(Debug, Clone)]
pub struct CachedResponse {
    pub body: Bytes,
    pub etag: String,
}

/// Cache key for `GET /api/v1/pins?overlay=news`:
/// `(date_str, norm_district, travel_alerts_only)`.
pub type DaySliceCacheKey = (String, Option<String>, bool);

/// Cache key for `GET /api/v1/pins?overlay=alerts`:
/// `(high_priority_only, district_id, category, severity)`.
pub type AlertsOverlayCacheKey = (bool, Option<String>, Option<String>, Option<String>);

/// Canonical cache key for developing events list/detail responses.
pub type EventsCacheKey = String;

/// Canonical cache key for `search`, `facets`, `clusters`, and `cluster_trace` caches.
pub type StringCacheKey = String;

/// Bounded Moka TTL caches matching Python `app/main.py::lifespan`.
///
/// Invalidations (`invalidate_all` and `invalidate_entries_if`) take effect lazily
/// for background memory reclamation, while Moka guarantees subsequent `get` calls
/// synchronously hide invalidated entries.
#[derive(Clone)]
pub struct AppCaches {
    /// `day_slice_cache`: max 256 entries, TTL 60s (supports selective date eviction).
    pub day_slice: Cache<DaySliceCacheKey, CachedResponse>,
    /// `alerts_overlay_cache`: max 128 entries, TTL 60s.
    pub alerts_overlay: Cache<AlertsOverlayCacheKey, CachedResponse>,
    /// `search_cache`: max 256 entries, TTL 60s.
    pub search: Cache<StringCacheKey, CachedResponse>,
    /// `facets_cache`: max 256 entries, TTL 30s.
    pub facets: Cache<StringCacheKey, CachedResponse>,
    /// `developing_events_cache`: max 64 entries, TTL 30s.
    pub developing_events: Cache<EventsCacheKey, CachedResponse>,
    /// `clusters_cache`: max 256 entries, TTL 60s.
    pub clusters: Cache<StringCacheKey, CachedResponse>,
    /// `cluster_trace_cache`: max 256 entries, TTL 60s.
    pub cluster_trace: Cache<StringCacheKey, CachedResponse>,
}

impl AppCaches {
    /// Construct all 7 bounded TTL caches with capacities and TTLs matching `main.py`.
    pub fn new() -> Self {
        Self {
            day_slice: Cache::builder()
                .max_capacity(256)
                .time_to_live(Duration::from_secs(60))
                .build(),
            alerts_overlay: Cache::builder()
                .max_capacity(128)
                .time_to_live(Duration::from_secs(60))
                .build(),
            search: Cache::builder()
                .max_capacity(256)
                .time_to_live(Duration::from_secs(60))
                .build(),
            facets: Cache::builder()
                .max_capacity(256)
                .time_to_live(Duration::from_secs(30))
                .build(),
            developing_events: Cache::builder()
                .max_capacity(64)
                .time_to_live(Duration::from_secs(30))
                .build(),
            clusters: Cache::builder()
                .max_capacity(256)
                .time_to_live(Duration::from_secs(60))
                .build(),
            cluster_trace: Cache::builder()
                .max_capacity(256)
                .time_to_live(Duration::from_secs(60))
                .build(),
        }
    }

    /// Selectively evict `day_slice` entries whose BST date is in `affected_dates`,
    /// or clear all entries when `affected_dates` is empty.
    ///
    /// Iterates the bounded (<= 256) key set directly to avoid accumulating Moka
    /// invalidation-closure predicates during idle read periods.
    pub async fn evict_day_slice(&self, affected_dates: &[String]) {
        if affected_dates.is_empty() {
            self.day_slice.invalidate_all();
            self.day_slice.run_pending_tasks().await;
            return;
        }
        let dates: HashSet<&str> = affected_dates.iter().map(String::as_str).collect();
        let keys: Vec<DaySliceCacheKey> = self
            .day_slice
            .iter()
            .filter(|(k, _)| dates.contains(k.0.as_str()))
            .map(|(k, _)| k.as_ref().clone())
            .collect();
        for key in keys {
            self.day_slice.invalidate(&key).await;
        }
    }

    /// Apply the Python `_outbox_listener_loop` invalidation matrix for a single outbox event.
    ///
    /// Moka marks invalidated entries immediately so concurrent `get` calls will never
    /// return stale values even before background maintenance removes them.
    pub async fn invalidate_for_outbox_event(&self, event_type: &str, affected_dates: &[String]) {
        match event_type {
            "alert_upserted" | "alert_expired" => {
                self.alerts_overlay.invalidate_all();
            }
            "developing_event_upserted" | "developing_event_retired" => {
                self.invalidate_events_mutation();
            }
            _ => {
                self.evict_day_slice(affected_dates).await;
                self.search.invalidate_all();
                self.facets.invalidate_all();
                self.clusters.invalidate_all();
                self.cluster_trace.invalidate_all();
            }
        }
    }

    /// Invalidate all caches affected by developing-event mutations (approval, unapproval,
    /// pinning, retiring, or cluster membership changes).
    pub fn invalidate_events_mutation(&self) {
        self.developing_events.invalidate_all();
        self.day_slice.invalidate_all();
        self.search.invalidate_all();
        self.facets.invalidate_all();
        self.clusters.invalidate_all();
        self.cluster_trace.invalidate_all();
    }
}

impl Default for AppCaches {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(tag: &'static str) -> CachedResponse {
        CachedResponse {
            body: Bytes::from_static(br#"{"ok":true}"#),
            etag: format!("\"{tag}\""),
        }
    }

    async fn seed_all(caches: &AppCaches) {
        caches
            .day_slice
            .insert(
                ("2026-12-20".to_string(), None, false),
                sample("ds-20"),
            )
            .await;
        caches
            .day_slice
            .insert(
                ("2026-12-21".to_string(), None, false),
                sample("ds-21"),
            )
            .await;
        caches
            .alerts_overlay
            .insert((true, None, None, None), sample("alerts"))
            .await;
        caches
            .search
            .insert("q=dhaka".to_string(), sample("search"))
            .await;
        caches
            .facets
            .insert("date=2026-12-20".to_string(), sample("facets"))
            .await;
        caches
            .developing_events
            .insert("list:false:20:none".to_string(), sample("events"))
            .await;
        caches
            .clusters
            .insert("date=2026-12-20".to_string(), sample("clusters"))
            .await;
        caches
            .cluster_trace
            .insert("trace-1".to_string(), sample("trace"))
            .await;
    }

    #[tokio::test]
    async fn get_insert_hit_and_miss() {
        let caches = AppCaches::new();
        let key: DaySliceCacheKey = ("2026-12-20".to_string(), Some("dhaka".to_string()), false);

        assert!(caches.day_slice.get(&key).await.is_none());

        let expected = sample("etag-1");
        caches.day_slice.insert(key.clone(), expected.clone()).await;

        let got = caches.day_slice.get(&key).await.expect("cache hit");
        assert_eq!(got.body, expected.body);
        assert_eq!(got.etag, expected.etag);
    }

    #[tokio::test]
    async fn evict_day_slice_selective_and_full() {
        let caches = AppCaches::new();
        let k20_all = ("2026-12-20".to_string(), None, false);
        let k20_dhaka = ("2026-12-20".to_string(), Some("dhaka".to_string()), true);
        let k21_all = ("2026-12-21".to_string(), None, false);
        let k22_ctg = ("2026-12-22".to_string(), Some("chattogram".to_string()), false);

        caches.day_slice.insert(k20_all.clone(), sample("a")).await;
        caches.day_slice.insert(k20_dhaka.clone(), sample("b")).await;
        caches.day_slice.insert(k21_all.clone(), sample("c")).await;
        caches.day_slice.insert(k22_ctg.clone(), sample("d")).await;

        caches.evict_day_slice(&["2026-12-20".to_string()]).await;

        assert!(caches.day_slice.get(&k20_all).await.is_none());
        assert!(caches.day_slice.get(&k20_dhaka).await.is_none());
        assert!(caches.day_slice.get(&k21_all).await.is_some());
        assert!(caches.day_slice.get(&k22_ctg).await.is_some());

        caches.evict_day_slice(&[]).await;

        assert!(caches.day_slice.get(&k21_all).await.is_none());
        assert!(caches.day_slice.get(&k22_ctg).await.is_none());
    }

    #[tokio::test]
    async fn invalidate_for_outbox_event_matrix() {
        let caches = AppCaches::new();
        let ds20 = ("2026-12-20".to_string(), None, false);
        let ds21 = ("2026-12-21".to_string(), None, false);
        let alerts_key = (true, None, None, None);
        let search_key = "q=dhaka".to_string();
        let facets_key = "date=2026-12-20".to_string();
        let events_key = "list:false:20:none".to_string();
        let clusters_key = "date=2026-12-20".to_string();
        let trace_key = "trace-1".to_string();

        // 1. alert_upserted clears only alerts_overlay.
        seed_all(&caches).await;
        caches.invalidate_for_outbox_event("alert_upserted", &[]).await;
        assert!(caches.alerts_overlay.get(&alerts_key).await.is_none());
        assert!(caches.day_slice.get(&ds20).await.is_some());
        assert!(caches.day_slice.get(&ds21).await.is_some());
        assert!(caches.search.get(&search_key).await.is_some());
        assert!(caches.facets.get(&facets_key).await.is_some());
        assert!(caches.developing_events.get(&events_key).await.is_some());
        assert!(caches.clusters.get(&clusters_key).await.is_some());
        assert!(caches.cluster_trace.get(&trace_key).await.is_some());

        // 2. developing_event_upserted clears developing_events, day_slice, search, facets, clusters, cluster_trace.
        seed_all(&caches).await;
        caches
            .invalidate_for_outbox_event("developing_event_upserted", &["2026-12-20".to_string()])
            .await;
        assert!(caches.developing_events.get(&events_key).await.is_none());
        assert!(caches.day_slice.get(&ds20).await.is_none());
        assert!(caches.day_slice.get(&ds21).await.is_none());
        assert!(caches.search.get(&search_key).await.is_none());
        assert!(caches.facets.get(&facets_key).await.is_none());
        assert!(caches.clusters.get(&clusters_key).await.is_none());
        assert!(caches.cluster_trace.get(&trace_key).await.is_none());
        assert!(caches.alerts_overlay.get(&alerts_key).await.is_some());

        // 3. cluster_upserted evicts matching day_slice dates + search, facets, clusters, cluster_trace.
        seed_all(&caches).await;
        caches
            .invalidate_for_outbox_event("cluster_upserted", &["2026-12-20".to_string()])
            .await;
        assert!(caches.day_slice.get(&ds20).await.is_none());
        assert!(caches.day_slice.get(&ds21).await.is_some());
        assert!(caches.search.get(&search_key).await.is_none());
        assert!(caches.facets.get(&facets_key).await.is_none());
        assert!(caches.clusters.get(&clusters_key).await.is_none());
        assert!(caches.cluster_trace.get(&trace_key).await.is_none());
        assert!(caches.alerts_overlay.get(&alerts_key).await.is_some());
        assert!(caches.developing_events.get(&events_key).await.is_some());
    }
}
