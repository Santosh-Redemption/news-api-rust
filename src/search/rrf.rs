//! Shared pre-filtered 3-way SQL RRF search engine (ParadeDB BM25 + pg_trgm + Gazetteer/Outlet).
//!
//! 1:1 port of `News/backend/app/api/search_engine.py`.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use uuid::Uuid;

use crate::bangla::normalize_bangla;
use crate::db::repo::EffectiveDevelopingFilter;
use crate::search::filter::{coverage_count_sql, local_only_sql};

pub const RRF_K: f64 = 60.0;

/// Escape `LIKE`/`ILIKE` wildcard characters (`\`, `%`, `_`).
pub fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

/// Pre-filters pushed inside every RRF retriever prior to `LIMIT K`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchPreFilter {
    pub content_type: Option<String>,
    pub content_types: Vec<String>,
    pub start_dt: Option<DateTime<Utc>>,
    pub end_dt: Option<DateTime<Utc>>,
    pub division_id: Option<String>,
    pub district_id: Option<String>,
    pub include_mentioned_districts: bool,
    pub upazila_id: Option<String>,
    pub categories: Vec<String>,
    pub precisions: Vec<String>,
    pub min_corroboration: Option<Decimal>,
    pub min_sources: Option<i32>,
    pub coverage_scope: Option<String>,
    pub local_only: bool,
    pub travel_alerts_only: bool,
    pub developing_only: bool,
    pub developing_filter: EffectiveDevelopingFilter,
    pub language: Option<String>,
    pub outlet_ids: Vec<String>,
    pub exclude_national: bool,
}

impl Default for SearchPreFilter {
    fn default() -> Self {
        Self {
            content_type: Some("news".to_owned()),
            content_types: Vec::new(),
            start_dt: None,
            end_dt: None,
            division_id: None,
            district_id: None,
            include_mentioned_districts: false,
            upazila_id: None,
            categories: Vec::new(),
            precisions: Vec::new(),
            min_corroboration: None,
            min_sources: None,
            coverage_scope: None,
            local_only: false,
            travel_alerts_only: false,
            developing_only: false,
            developing_filter: EffectiveDevelopingFilter::Manual,
            language: None,
            outlet_ids: Vec::new(),
            exclude_national: false,
        }
    }
}

/// Expand raw queries with `normalize_bangla()` and deduplicate preserving order.
pub fn collect_distinct_terms(query_texts: &[String]) -> Vec<String> {
    let mut ordered = Vec::new();
    let mut seen = HashSet::new();
    for raw in query_texts {
        let cleaned = raw.trim();
        if cleaned.is_empty() {
            continue;
        }
        let normalized = normalize_bangla(cleaned);
        for candidate in [cleaned, normalized.as_str()] {
            if !candidate.is_empty() && seen.insert(candidate.to_owned()) {
                ordered.push(candidate.to_owned());
            }
        }
    }
    ordered
}

#[inline]
fn push_filter_sep(qb: &mut QueryBuilder<Postgres>, has_clause: &mut bool) {
    if *has_clause {
        qb.push(" AND ");
    } else {
        qb.push(" AND (");
        *has_clause = true;
    }
}

/// Append ` AND (...)` pre-filter predicates matching `search_engine.py::_build_cluster_where`.
pub fn push_search_pre_filter(
    qb: &mut QueryBuilder<Postgres>,
    filters: &SearchPreFilter,
    alias: &str,
) {
    let mut has_clause = false;

    if !filters.content_types.is_empty() {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.content_type = ANY("));
        qb.push_bind(filters.content_types.clone());
        qb.push(")");
    } else if let Some(ref ct) = filters.content_type {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.content_type = "));
        qb.push_bind(ct.clone());
    }

    if let Some(start) = filters.start_dt {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.event_time >= "));
        qb.push_bind(start);
    }
    if let Some(end) = filters.end_dt {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.event_time < "));
        qb.push_bind(end);
    }

    if let Some(ref div_id) = filters.division_id {
        push_filter_sep(qb, &mut has_clause);
        if filters.include_mentioned_districts {
            qb.push(format!(
                "({alias}.district_id IN (SELECT id FROM districts WHERE division_id = "
            ));
            qb.push_bind(div_id.clone());
            qb.push(") OR EXISTS (SELECT 1 FROM districts d_m WHERE d_m.division_id = ");
            qb.push_bind(div_id.clone());
            qb.push(format!(
                " AND d_m.id = ANY({alias}.mentioned_district_ids)))"
            ));
        } else {
            qb.push(format!(
                "{alias}.district_id IN (SELECT id FROM districts WHERE division_id = "
            ));
            qb.push_bind(div_id.clone());
            qb.push(")");
        }
    }

    if let Some(ref dist_id) = filters.district_id {
        push_filter_sep(qb, &mut has_clause);
        if filters.include_mentioned_districts {
            qb.push(format!("({alias}.district_id = "));
            qb.push_bind(dist_id.clone());
            qb.push(" OR ");
            qb.push_bind(dist_id.clone());
            qb.push(format!(" = ANY({alias}.mentioned_district_ids))"));
        } else {
            qb.push(format!("{alias}.district_id = "));
            qb.push_bind(dist_id.clone());
        }
    }

    if let Some(ref upazila_id) = filters.upazila_id {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.upazila_id = "));
        qb.push_bind(upazila_id.clone());
    }

    if !filters.categories.is_empty() {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.category = ANY("));
        qb.push_bind(filters.categories.clone());
        qb.push(")");
    }

    if !filters.precisions.is_empty() {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.location_precision = ANY("));
        qb.push_bind(filters.precisions.clone());
        qb.push(")");
    }

    if filters.exclude_national {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.location_precision != 'National'"));
    }

    if let Some(min_corr) = filters.min_corroboration {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.corroboration_index >= "));
        qb.push_bind(min_corr);
    }

    if let Some(min_sources) = filters.min_sources {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!(
            "{} >= ",
            coverage_count_sql(alias, "unique_original_count")
        ));
        qb.push_bind(min_sources);
    }

    if filters.local_only {
        push_filter_sep(qb, &mut has_clause);
        qb.push(local_only_sql(alias));
    }

    if let Some(ref scope) = filters.coverage_scope {
        match scope.as_str() {
            "international" => {
                push_filter_sep(qb, &mut has_clause);
                qb.push(format!(
                    "{} > 0",
                    coverage_count_sql(alias, "international_count")
                ));
            }
            "national" => {
                push_filter_sep(qb, &mut has_clause);
                qb.push(format!(
                    "{} > 0",
                    coverage_count_sql(alias, "national_count")
                ));
            }
            "local" => {
                push_filter_sep(qb, &mut has_clause);
                qb.push(format!("{} > 0", coverage_count_sql(alias, "local_count")));
            }
            "local_only" if !filters.local_only => {
                push_filter_sep(qb, &mut has_clause);
                qb.push(local_only_sql(alias));
            }
            _ => {}
        }
    }

    if filters.travel_alerts_only {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!("{alias}.is_travel_alert IS TRUE"));
    }

    if filters.developing_only {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!(
            "EXISTS (SELECT 1 FROM developing_events de_f \
             WHERE de_f.id = {alias}.developing_event_id \
             AND de_f.status IN ('developing', 'monitoring') \
             AND de_f.is_force_retired IS FALSE"
        ));
        match &filters.developing_filter {
            EffectiveDevelopingFilter::Manual => {
                qb.push(" AND de_f.is_approved IS TRUE)");
            }
            EffectiveDevelopingFilter::Open => {
                qb.push(")");
            }
            EffectiveDevelopingFilter::Autopilot(auto_ids) => {
                if auto_ids.is_empty() {
                    qb.push(" AND de_f.is_approved IS TRUE)");
                } else {
                    qb.push(" AND (de_f.is_approved IS TRUE OR de_f.id = ANY(");
                    qb.push_bind(auto_ids.clone());
                    qb.push(")))");
                }
            }
        }
    }

    if let Some(ref lang) = filters.language {
        push_filter_sep(qb, &mut has_clause);
        if lang == "bilingual" {
            qb.push(format!(
                "{alias}.cluster_languages @> ARRAY['bn','en']::text[]"
            ));
        } else {
            qb.push_bind(lang.clone());
            qb.push(format!(" = ANY({alias}.cluster_languages)"));
        }
    }

    if !filters.outlet_ids.is_empty() {
        push_filter_sep(qb, &mut has_clause);
        qb.push(format!(
            "EXISTS (SELECT 1 FROM news_articles na_f \
             WHERE na_f.cluster_id = {alias}.id \
             AND na_f.is_wire_duplicate IS FALSE \
             AND na_f.outlet_id = ANY("
        ));
        qb.push_bind(filters.outlet_ids.clone());
        qb.push("))");
    }

    if has_clause {
        qb.push(")");
    }
}

fn add_ranked(scores: &mut HashMap<Uuid, f64>, ids: Vec<Uuid>) {
    for (idx, cid) in ids.into_iter().enumerate() {
        let rank = (idx + 1) as f64;
        *scores.entry(cid).or_insert(0.0) += 1.0 / (RRF_K + rank);
    }
}

/// Fuse ParadeDB BM25, `pg_trgm` similarity, and Gazetteer/Outlet matches via RRF (`k=60`).
pub async fn compute_rrf_scores(
    pool: &PgPool,
    query_texts: &[String],
    filters: Option<&SearchPreFilter>,
    per_retriever_limit: i64,
    score_precision: Option<u32>,
) -> Result<HashMap<Uuid, f64>, sqlx::Error> {
    let terms = collect_distinct_terms(query_texts);
    if terms.is_empty() {
        return Ok(HashMap::new());
    }

    let mut tx = pool.begin().await?;
    let mut scores: HashMap<Uuid, f64> = HashMap::new();

    // 1. ParadeDB BM25 (applied with pre-filters inside a SAVEPOINT)
    sqlx::query("SAVEPOINT bm25_sp").execute(&mut *tx).await?;
    let mut bm25_qb: QueryBuilder<Postgres> =
        QueryBuilder::new("SELECT nc.id, pdb.score(nc.id) AS score FROM news_clusters nc WHERE (");
    for (idx, term) in terms.iter().enumerate() {
        if idx > 0 {
            bm25_qb.push(" OR ");
        }
        bm25_qb.push("nc.headline_en @@@ pdb.match(");
        bm25_qb.push_bind(term.clone());
        bm25_qb.push(", conjunction_mode => false) OR nc.headline_bn @@@ pdb.match(");
        bm25_qb.push_bind(term.clone());
        bm25_qb.push(", conjunction_mode => false) OR nc.summary_en @@@ pdb.match(");
        bm25_qb.push_bind(term.clone());
        bm25_qb.push(", conjunction_mode => false) OR nc.summary_bn @@@ pdb.match(");
        bm25_qb.push_bind(term.clone());
        bm25_qb.push(", conjunction_mode => false)");
    }
    bm25_qb.push(")");
    if let Some(f) = filters {
        push_search_pre_filter(&mut bm25_qb, f, "nc");
    }
    bm25_qb.push(" ORDER BY score DESC, nc.id ASC LIMIT ");
    bm25_qb.push_bind(per_retriever_limit);

    match bm25_qb.build().fetch_all(&mut *tx).await {
        Ok(rows) => {
            sqlx::query("RELEASE SAVEPOINT bm25_sp")
                .execute(&mut *tx)
                .await?;
            let mut ids = Vec::with_capacity(rows.len());
            for row in rows {
                ids.push(row.try_get::<Uuid, _>(0)?);
            }
            add_ranked(&mut scores, ids);
        }
        Err(err) => {
            // ParadeDB can reject punctuation-only or non-tokenizable queries; degrade gracefully.
            tracing::debug!(error = %err, "BM25 retriever failed; falling back to trgm and entity retrievers");
            sqlx::query("ROLLBACK TO SAVEPOINT bm25_sp")
                .execute(&mut *tx)
                .await?;
        }
    }

    // 2. pg_trgm word_similarity across bilingual headlines + summaries
    const DOC_EXPR: &str =
        "nc.headline_en || ' ' || nc.headline_bn || ' ' || nc.summary_en || ' ' || nc.summary_bn";
    let mut trgm_qb: QueryBuilder<Postgres> = QueryBuilder::new("SELECT nc.id, ");
    if terms.len() > 1 {
        trgm_qb.push("GREATEST(");
    }
    for (idx, term) in terms.iter().enumerate() {
        if idx > 0 {
            trgm_qb.push(", ");
        }
        trgm_qb.push("word_similarity(");
        trgm_qb.push_bind(term.clone());
        trgm_qb.push(format!(", {DOC_EXPR})"));
    }
    if terms.len() > 1 {
        trgm_qb.push(")");
    }
    trgm_qb.push(" AS sim FROM news_clusters nc WHERE (");
    for (idx, term) in terms.iter().enumerate() {
        if idx > 0 {
            trgm_qb.push(" OR ");
        }
        trgm_qb.push("word_similarity(");
        trgm_qb.push_bind(term.clone());
        trgm_qb.push(format!(", {DOC_EXPR}) >= 0.30"));
    }
    trgm_qb.push(")");
    if let Some(f) = filters {
        push_search_pre_filter(&mut trgm_qb, f, "nc");
    }
    trgm_qb.push(" ORDER BY sim DESC, nc.id ASC LIMIT ");
    trgm_qb.push_bind(per_retriever_limit);

    let trgm_rows = trgm_qb.build().fetch_all(&mut *tx).await?;
    let mut trgm_ids = Vec::with_capacity(trgm_rows.len());
    for row in trgm_rows {
        trgm_ids.push(row.try_get::<Uuid, _>(0)?);
    }
    add_ranked(&mut scores, trgm_ids);

    // 3. Gazetteer (division/district/upazila/landmark/locality) + Outlet matches
    let mut ent_qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT cid, best_match, event_time FROM ( \
         SELECT nc.id AS cid, nc.event_time, MIN(CASE WHEN ",
    );
    for (idx, term) in terms.iter().enumerate() {
        if idx > 0 {
            ent_qb.push(" OR ");
        }
        ent_qb.push("lower(COALESCE(d.name_en, '')) = lower(");
        ent_qb.push_bind(term.clone());
        ent_qb.push(") OR COALESCE(d.name_bn_norm, '') = ");
        ent_qb.push_bind(term.clone());
        ent_qb.push(" OR lower(COALESCE(dv.name_en, '')) = lower(");
        ent_qb.push_bind(term.clone());
        ent_qb.push(") OR COALESCE(dv.name_bn_norm, '') = ");
        ent_qb.push_bind(term.clone());
        ent_qb.push(" OR lower(COALESCE(u.name_en, '')) = lower(");
        ent_qb.push_bind(term.clone());
        ent_qb.push(") OR COALESCE(u.name_bn_norm, '') = ");
        ent_qb.push_bind(term.clone());
        ent_qb.push(" OR lower(COALESCE(o.name_en, '')) = lower(");
        ent_qb.push_bind(term.clone());
        ent_qb.push(") OR COALESCE(o.name_bn, '') = ");
        ent_qb.push_bind(term.clone());
        ent_qb.push(" OR lower(COALESCE(o.id, '')) = lower(");
        ent_qb.push_bind(term.clone());
        ent_qb.push(")");
    }
    ent_qb.push(
        " THEN 1 ELSE 2 END) AS best_match \
         FROM news_clusters nc \
         LEFT JOIN districts d ON nc.district_id = d.id \
         LEFT JOIN divisions dv ON d.division_id = dv.id \
         LEFT JOIN upazilas u ON nc.upazila_id = u.id \
         LEFT JOIN news_articles na ON na.cluster_id = nc.id \
         LEFT JOIN outlets o ON na.outlet_id = o.id \
         WHERE (",
    );
    for (idx, term) in terms.iter().enumerate() {
        if idx > 0 {
            ent_qb.push(" OR ");
        }
        let pat = format!("%{}%", escape_like(term));
        for col in [
            "d.name_en",
            "d.name_bn_norm",
            "dv.name_en",
            "dv.name_bn_norm",
            "u.name_en",
            "u.name_bn_norm",
            "nc.resolved_landmark",
            "COALESCE(nc.locality_name_en, '')",
            "COALESCE(nc.locality_name_bn, '')",
            "o.id",
            "o.name_en",
            "o.name_bn",
        ] {
            if col != "d.name_en" {
                ent_qb.push(" OR ");
            }
            ent_qb.push(format!("{col} ILIKE "));
            ent_qb.push_bind(pat.clone());
            ent_qb.push(" ESCAPE '\\'");
        }
    }
    ent_qb.push(")");
    if let Some(f) = filters {
        push_search_pre_filter(&mut ent_qb, f, "nc");
    }
    ent_qb.push(
        " GROUP BY nc.id, nc.event_time) matched \
         ORDER BY best_match ASC, event_time DESC, cid ASC LIMIT ",
    );
    ent_qb.push_bind(per_retriever_limit);

    let ent_rows = ent_qb.build().fetch_all(&mut *tx).await?;
    let mut ent_ids = Vec::with_capacity(ent_rows.len());
    for row in ent_rows {
        ent_ids.push(row.try_get::<Uuid, _>(0)?);
    }
    add_ranked(&mut scores, ent_ids);

    tx.rollback().await?;

    if let Some(precision) = score_precision {
        let factor = 10_f64.powi(precision as i32);
        for val in scores.values_mut() {
            *val = (*val * factor).round_ties_even() / factor;
        }
    }

    Ok(scores)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escape_like_escapes_backslash_and_wildcards() {
        assert_eq!(escape_like(r"100%_match\path"), r"100\%\_match\\path");
        assert_eq!(escape_like("dhaka flood"), "dhaka flood");
        assert_eq!(escape_like(""), "");
    }

    #[test]
    fn collect_distinct_terms_normalizes_and_deduplicates() {
        let raw = vec![
            "   ".to_owned(),
            "ঢাকা".to_owned(),
            "ঢাকা".to_owned(),
            "  \u{09af}\u{09bc}  ".to_owned(), // decomposed য়
            "dhaka".to_owned(),
        ];
        let terms = collect_distinct_terms(&raw);
        assert_eq!(terms, vec!["ঢাকা", "\u{09af}\u{09bc}", "\u{09df}", "dhaka"]);
    }

    #[test]
    fn search_pre_filter_default_matches_python() {
        let f = SearchPreFilter::default();
        assert_eq!(f.content_type.as_deref(), Some("news"));
        assert!(f.content_types.is_empty());
        assert!(!f.include_mentioned_districts);
        assert!(!f.local_only);
        assert!(!f.travel_alerts_only);
        assert!(!f.developing_only);
        assert!(!f.exclude_national);
    }
}
