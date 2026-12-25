//! Shared query parser, date-window resolver, and SQL condition builder for feed filters.
//!
//! 1:1 port of `News/backend/app/api/filter_query.py`.

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::{Postgres, QueryBuilder};

use crate::db::repo::EffectiveDevelopingFilter;
use crate::error::ApiError;
use crate::search::rrf::SearchPreFilter;
use crate::time::{bst_day_bounds, parse_bst_date};

pub const VALID_PRECISIONS: &[&str] = &["Exact", "Upazila", "District-wide", "National"];
pub const VALID_CATEGORIES: &[&str] = &[
    "transport",
    "weather_disaster",
    "civic",
    "crime",
    "economy",
    "politics",
    "health",
    "education",
    "other",
];
pub const VALID_CONTENT_TYPES: &[&str] = &["news", "opinion", "editorial", "feature", "analysis"];
pub const VALID_LANGUAGES: &[&str] = &["bn", "en", "bilingual"];
pub const VALID_COVERAGE_SCOPES: &[&str] = &["international", "national", "local", "local_only"];
pub const VALID_SORT_MODES: &[&str] = &["newest", "oldest", "corroboration", "sources", "relevance"];
pub const VALID_SKIP_DIMENSIONS: &[&str] = &[
    "category",
    "division",
    "precision",
    "content_type",
    "language",
    "coverage_scope",
];
pub const MAX_OUTLET_IDS: usize = 20;

/// Normalized filter parameters shared across `/clusters`, `/facets`, and RRF pre-filtering.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ParsedClusterFilters {
    pub precisions: Vec<String>,
    pub categories: Vec<String>,
    pub content_types: Vec<String>,
    pub date: Option<NaiveDate>,
    pub date_from: Option<NaiveDate>,
    pub date_to: Option<NaiveDate>,
    pub all_dates: bool,
    pub division_id: Option<String>,
    pub district_id: Option<String>,
    pub upazila_id: Option<String>,
    pub include_mentioned_districts: bool,
    pub exclude_national: bool,
    pub min_corroboration: Option<Decimal>,
    pub min_sources: Option<i32>,
    pub coverage_scope: Option<String>,
    pub local_only: bool,
    pub travel_alerts_only: bool,
    pub developing_only: bool,
    pub developing_filter: EffectiveDevelopingFilter,
    pub language: Option<String>,
    pub outlet_ids: Vec<String>,
    pub q: Option<String>,
    pub sort: Option<String>,
}

impl ParsedClusterFilters {
    /// Deterministic canonical cache key representing all normalized filter fields.
    pub fn cache_key_string(&self) -> String {
        let mut precisions = self.precisions.clone();
        precisions.sort();
        let mut categories = self.categories.clone();
        categories.sort();
        let mut content_types = self.content_types.clone();
        content_types.sort();
        let mut outlet_ids = self.outlet_ids.clone();
        outlet_ids.sort();
        let developing_filter_key = if self.developing_only {
            match &self.developing_filter {
                EffectiveDevelopingFilter::Manual => Some(serde_json::json!(["manual"])),
                EffectiveDevelopingFilter::Open => Some(serde_json::json!(["open"])),
                EffectiveDevelopingFilter::Autopilot(ids) => {
                    let mut sorted_ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
                    sorted_ids.sort();
                    Some(serde_json::json!(["autopilot", sorted_ids]))
                }
            }
        } else {
            None
        };

        serde_json::json!([
            precisions,
            categories,
            content_types,
            self.date.map(|d| d.format("%Y-%m-%d").to_string()),
            self.date_from.map(|d| d.format("%Y-%m-%d").to_string()),
            self.date_to.map(|d| d.format("%Y-%m-%d").to_string()),
            self.all_dates,
            self.division_id,
            self.district_id,
            self.upazila_id,
            self.include_mentioned_districts,
            self.exclude_national,
            self.min_corroboration.map(|d| d.normalize().to_string()),
            self.min_sources,
            self.coverage_scope,
            self.local_only,
            self.travel_alerts_only,
            self.developing_only,
            developing_filter_key,
            self.language,
            outlet_ids,
            self.q,
            self.sort,
        ])
        .to_string()
    }
}

fn parse_csv_enum(
    raw: Option<&str>,
    field: &str,
    valid_values: &[&str],
) -> Result<Vec<String>, ApiError> {
    let Some(raw_val) = raw else {
        return Ok(Vec::new());
    };
    let cleaned = raw_val.trim();
    if cleaned.is_empty() {
        return Err(ApiError::invalid_parameter(format!(
            "Parameter '{field}' cannot be blank."
        )));
    }
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in cleaned.split(',') {
        let token = part.trim();
        if token.is_empty() || !valid_values.contains(&token) {
            return Err(ApiError::invalid_parameter(format!(
                "Invalid {field} value '{token}'."
            )));
        }
        if seen.insert(token.to_owned()) {
            out.push(token.to_owned());
        }
    }
    Ok(out)
}

fn parse_csv_outlets(raw: Option<&str>) -> Result<Vec<String>, ApiError> {
    let Some(raw_val) = raw else {
        return Ok(Vec::new());
    };
    let cleaned = raw_val.trim();
    if cleaned.is_empty() {
        return Err(ApiError::invalid_parameter(
            "Parameter 'outlet_id' cannot be blank.",
        ));
    }
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in cleaned.split(',') {
        let token = part.trim();
        if token.is_empty() {
            return Err(ApiError::invalid_parameter(
                "Empty segment in 'outlet_id'.",
            ));
        }
        if seen.insert(token.to_owned()) {
            out.push(token.to_owned());
        }
    }
    if out.len() > MAX_OUTLET_IDS {
        return Err(ApiError::invalid_parameter(format!(
            "At most {MAX_OUTLET_IDS} outlet_id values may be supplied."
        )));
    }
    Ok(out)
}

fn parse_single_enum(
    raw: Option<&str>,
    field: &str,
    valid_values: &[&str],
) -> Result<Option<String>, ApiError> {
    let Some(raw_val) = raw else {
        return Ok(None);
    };
    let cleaned = raw_val.trim();
    if cleaned.is_empty() || !valid_values.contains(&cleaned) {
        return Err(ApiError::invalid_parameter(format!(
            "Invalid {field} '{raw_val}'."
        )));
    }
    Ok(Some(cleaned.to_owned()))
}

fn trim_non_empty(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Convert a validated finite non-negative `f64` corroboration threshold into a `Decimal`.
///
/// Positive values smaller than `Decimal`'s 28-digit scale (e.g. `1e-29`) clamp to the
/// smallest positive `Decimal` (`1e-28`) so `corroboration_index >= $1` still excludes `0.00`.
pub fn f64_to_corroboration_decimal(v: f64) -> Decimal {
    if v <= 0.0 {
        return Decimal::ZERO;
    }
    if let Some(dec) = Decimal::from_f64_retain(v)
        && !dec.is_zero()
    {
        return dec.normalize();
    }
    Decimal::new(1, 28)
}

fn parse_min_corroboration(raw: Option<f64>) -> Result<Option<Decimal>, ApiError> {
    let Some(val) = raw else {
        return Ok(None);
    };
    if !val.is_finite() || !(0.0..=100.0).contains(&val) {
        return Err(ApiError::invalid_parameter(
            "Parameter 'min_corroboration' must be a finite number between 0 and 100.",
        ));
    }
    Ok(Some(f64_to_corroboration_decimal(val)))
}

/// Validate and normalize raw query parameters into `ParsedClusterFilters`.
#[allow(clippy::too_many_arguments)]
pub fn parse_cluster_filters(
    precision: Option<&str>,
    category: Option<&str>,
    content_type: Option<&str>,
    date_raw: Option<&str>,
    from_raw: Option<&str>,
    to_raw: Option<&str>,
    all_dates: bool,
    division_id: Option<&str>,
    district_id: Option<&str>,
    upazila_id: Option<&str>,
    include_mentioned_districts: bool,
    exclude_national: bool,
    min_corroboration: Option<f64>,
    min_sources: Option<i32>,
    coverage_scope: Option<&str>,
    local_only: bool,
    travel_alerts_only: bool,
    developing_only: bool,
    language: Option<&str>,
    outlet_id: Option<&str>,
    q: Option<&str>,
    sort: Option<&str>,
) -> Result<ParsedClusterFilters, ApiError> {
    let precisions = parse_csv_enum(precision, "precision", VALID_PRECISIONS)?;
    let categories = parse_csv_enum(category, "category", VALID_CATEGORIES)?;
    let content_types = parse_csv_enum(content_type, "content_type", VALID_CONTENT_TYPES)?;
    let outlet_ids = parse_csv_outlets(outlet_id)?;

    let date = parse_bst_date(date_raw, false)?;
    let date_from = parse_bst_date(from_raw, false)?;
    let date_to = parse_bst_date(to_raw, false)?;

    let parsed_min_corr = parse_min_corroboration(min_corroboration)?;

    if let Some(ms) = min_sources
        && !(1..=100).contains(&ms)
    {
        return Err(ApiError::invalid_parameter(
            "Parameter 'min_sources' must be between 1 and 100.",
        ));
    }

    let parsed_scope = parse_single_enum(coverage_scope, "coverage_scope", VALID_COVERAGE_SCOPES)?;
    let parsed_lang = parse_single_enum(language, "language", VALID_LANGUAGES)?;
    let parsed_sort = parse_single_enum(sort, "sort", VALID_SORT_MODES)?;

    Ok(ParsedClusterFilters {
        precisions,
        categories,
        content_types,
        date,
        date_from,
        date_to,
        all_dates,
        division_id: trim_non_empty(division_id),
        district_id: trim_non_empty(district_id),
        upazila_id: trim_non_empty(upazila_id),
        include_mentioned_districts,
        exclude_national,
        min_corroboration: parsed_min_corr,
        min_sources,
        coverage_scope: parsed_scope,
        local_only,
        travel_alerts_only,
        developing_only,
        developing_filter: EffectiveDevelopingFilter::Manual,
        language: parsed_lang,
        outlet_ids,
        q: trim_non_empty(q),
        sort: parsed_sort,
    })
}

/// Inclusive UTC start, exclusive UTC end, and echoed BST date label.
pub type DateBounds = (Option<DateTime<Utc>>, Option<DateTime<Utc>>, String);

/// Resolve inclusive BST start / exclusive end UTC instants and response echo date string.
pub fn resolve_date_bounds(
    parsed: &ParsedClusterFilters,
    today: NaiveDate,
) -> Result<DateBounds, ApiError> {
    if parsed.date.is_some() && (parsed.date_from.is_some() || parsed.date_to.is_some()) {
        return Err(ApiError::invalid_parameter(
            "Cannot combine 'date' with 'from'/'to'.",
        ));
    }
    if let (Some(d_from), Some(d_to)) = (parsed.date_from, parsed.date_to)
        && d_from > d_to
    {
        return Err(ApiError::invalid_parameter(
            "Parameter 'from' must be on or before 'to'.",
        ));
    }

    if let Some(d) = parsed.date {
        let (start_dt, end_dt) = bst_day_bounds(d);
        return Ok((Some(start_dt), Some(end_dt), d.format("%Y-%m-%d").to_string()));
    }

    if parsed.date_from.is_some() || parsed.date_to.is_some() {
        let start_dt = parsed.date_from.map(|d| bst_day_bounds(d).0);
        let end_dt = parsed.date_to.map(|d| bst_day_bounds(d).1);
        let echo_date = parsed
            .date_to
            .or(parsed.date_from)
            .unwrap_or(today)
            .format("%Y-%m-%d")
            .to_string();
        return Ok((start_dt, end_dt, echo_date));
    }

    // Legacy Map National Banner compatibility: precision=National with no date/range/all_dates
    // defaults to today BST.
    if parsed.precisions.len() == 1 && parsed.precisions[0] == "National" && !parsed.all_dates {
        let (start_dt, end_dt) = bst_day_bounds(today);
        return Ok((
            Some(start_dt),
            Some(end_dt),
            today.format("%Y-%m-%d").to_string(),
        ));
    }

    Ok((None, None, today.format("%Y-%m-%d").to_string()))
}

/// Return effective `content_type` filter values preserving Map National Banner v2.1 §2.
pub fn effective_content_types(parsed: &ParsedClusterFilters) -> Vec<String> {
    if !parsed.content_types.is_empty() {
        return parsed.content_types.clone();
    }
    if parsed.precisions.len() == 1
        && parsed.precisions[0] == "National"
        && !parsed.all_dates
        && parsed.date_from.is_none()
        && parsed.date_to.is_none()
    {
        return vec!["news".to_owned()];
    }
    Vec::new()
}

/// Return SQL integer expression for a `coverage_breakdown` JSONB counter.
pub fn coverage_count_sql(alias: &str, field: &str) -> String {
    format!("COALESCE(({alias}.coverage_breakdown->>'{field}')::int, 0)")
}

pub(crate) fn local_only_sql(alias: &str) -> String {
    format!(
        "{} > 0 AND {} = 0 AND {} = 0",
        coverage_count_sql(alias, "local_count"),
        coverage_count_sql(alias, "national_count"),
        coverage_count_sql(alias, "international_count"),
    )
}

#[inline]
fn push_sep(qb: &mut QueryBuilder<Postgres>, has_where: &mut bool) {
    if *has_where {
        qb.push(" AND ");
    } else {
        qb.push(" WHERE ");
        *has_where = true;
    }
}

/// Append parameterized `WHERE` / `AND` predicates for `news_clusters` queries and facets.
pub fn push_cluster_conditions(
    qb: &mut QueryBuilder<Postgres>,
    parsed: &ParsedClusterFilters,
    start_dt: Option<DateTime<Utc>>,
    end_dt: Option<DateTime<Utc>>,
    skip_dimension: Option<&str>,
    alias: &str,
    has_where: &mut bool,
) {
    if let Some(dim) = skip_dimension {
        assert!(
            VALID_SKIP_DIMENSIONS.contains(&dim),
            "Unsupported skip_dimension: {dim:?}"
        );
    }

    if let Some(start) = start_dt {
        push_sep(qb, has_where);
        qb.push(format!("{alias}.event_time >= "));
        qb.push_bind(start);
    }
    if let Some(end) = end_dt {
        push_sep(qb, has_where);
        qb.push(format!("{alias}.event_time < "));
        qb.push_bind(end);
    }

    if skip_dimension != Some("precision") && !parsed.precisions.is_empty() {
        push_sep(qb, has_where);
        qb.push(format!("{alias}.location_precision = ANY("));
        qb.push_bind(parsed.precisions.clone());
        qb.push(")");
    }
    if parsed.exclude_national {
        push_sep(qb, has_where);
        qb.push(format!("{alias}.location_precision != 'National'"));
    }

    if skip_dimension != Some("division")
        && let Some(ref div_id) = parsed.division_id
    {
        push_sep(qb, has_where);
        if parsed.include_mentioned_districts {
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

    if let Some(ref dist_id) = parsed.district_id {
        push_sep(qb, has_where);
        if parsed.include_mentioned_districts {
            qb.push(format!("({alias}.district_id = "));
            qb.push_bind(dist_id.clone());
            qb.push(format!(" OR {alias}.mentioned_district_ids @> ARRAY["));
            qb.push_bind(dist_id.clone());
            qb.push("]::text[])");
        } else {
            qb.push(format!("{alias}.district_id = "));
            qb.push_bind(dist_id.clone());
        }
    }

    if let Some(ref upazila_id) = parsed.upazila_id {
        push_sep(qb, has_where);
        qb.push(format!("{alias}.upazila_id = "));
        qb.push_bind(upazila_id.clone());
    }

    if skip_dimension != Some("category") && !parsed.categories.is_empty() {
        push_sep(qb, has_where);
        qb.push(format!("{alias}.category = ANY("));
        qb.push_bind(parsed.categories.clone());
        qb.push(")");
    }

    if skip_dimension != Some("content_type") {
        let eff_ct = effective_content_types(parsed);
        if !eff_ct.is_empty() {
            push_sep(qb, has_where);
            qb.push(format!("{alias}.content_type = ANY("));
            qb.push_bind(eff_ct);
            qb.push(")");
        }
    }

    if let Some(min_corr) = parsed.min_corroboration {
        push_sep(qb, has_where);
        qb.push(format!("{alias}.corroboration_index >= "));
        qb.push_bind(min_corr);
    }

    if let Some(min_sources) = parsed.min_sources {
        push_sep(qb, has_where);
        qb.push(format!(
            "{} >= ",
            coverage_count_sql(alias, "unique_original_count")
        ));
        qb.push_bind(min_sources);
    }

    if parsed.local_only {
        push_sep(qb, has_where);
        qb.push(local_only_sql(alias));
    }

    if skip_dimension != Some("coverage_scope")
        && let Some(ref scope) = parsed.coverage_scope
    {
        match scope.as_str() {
            "international" => {
                push_sep(qb, has_where);
                qb.push(format!(
                    "{} > 0",
                    coverage_count_sql(alias, "international_count")
                ));
            }
            "national" => {
                push_sep(qb, has_where);
                qb.push(format!(
                    "{} > 0",
                    coverage_count_sql(alias, "national_count")
                ));
            }
            "local" => {
                push_sep(qb, has_where);
                qb.push(format!("{} > 0", coverage_count_sql(alias, "local_count")));
            }
            "local_only" if !parsed.local_only => {
                push_sep(qb, has_where);
                qb.push(local_only_sql(alias));
            }
            _ => {}
        }
    }

    if parsed.travel_alerts_only {
        push_sep(qb, has_where);
        qb.push(format!("{alias}.is_travel_alert IS TRUE"));
    }

    if parsed.developing_only {
        push_sep(qb, has_where);
        qb.push(format!(
            "EXISTS (SELECT 1 FROM developing_events de_f \
             WHERE de_f.id = {alias}.developing_event_id \
             AND de_f.status IN ('developing', 'monitoring') \
             AND de_f.is_force_retired IS FALSE"
        ));
        match &parsed.developing_filter {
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

    if skip_dimension != Some("language")
        && let Some(ref lang) = parsed.language
    {
        push_sep(qb, has_where);
        if lang == "bilingual" {
            qb.push(format!(
                "{alias}.cluster_languages @> ARRAY['bn','en']::text[]"
            ));
        } else {
            qb.push(format!("{alias}.cluster_languages @> ARRAY["));
            qb.push_bind(lang.clone());
            qb.push("]::text[]");
        }
    }

    if !parsed.outlet_ids.is_empty() {
        push_sep(qb, has_where);
        qb.push(format!(
            "EXISTS (SELECT 1 FROM news_articles na_f \
             WHERE na_f.cluster_id = {alias}.id \
             AND na_f.is_wire_duplicate IS FALSE \
             AND na_f.outlet_id = ANY("
        ));
        qb.push_bind(parsed.outlet_ids.clone());
        qb.push("))");
    }
}

/// Convert `ParsedClusterFilters` into a `SearchPreFilter` for 3-way RRF search.
pub fn to_search_pre_filter(
    parsed: &ParsedClusterFilters,
    start_dt: Option<DateTime<Utc>>,
    end_dt: Option<DateTime<Utc>>,
) -> SearchPreFilter {
    SearchPreFilter {
        content_type: None,
        content_types: effective_content_types(parsed),
        start_dt,
        end_dt,
        division_id: parsed.division_id.clone(),
        district_id: parsed.district_id.clone(),
        include_mentioned_districts: parsed.include_mentioned_districts,
        upazila_id: parsed.upazila_id.clone(),
        categories: parsed.categories.clone(),
        precisions: parsed.precisions.clone(),
        min_corroboration: parsed.min_corroboration,
        min_sources: parsed.min_sources,
        coverage_scope: parsed.coverage_scope.clone(),
        local_only: parsed.local_only,
        travel_alerts_only: parsed.travel_alerts_only,
        developing_only: parsed.developing_only,
        developing_filter: parsed.developing_filter.clone(),
        language: parsed.language.clone(),
        outlet_ids: parsed.outlet_ids.clone(),
        exclude_national: parsed.exclude_national,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn default_parse() -> ParsedClusterFilters {
        parse_cluster_filters(
            None, None, None, None, None, None, false, None, None, None, false, false, None, None,
            None, false, false, false, None, None, None, None,
        )
        .expect("default filters parse")
    }

    #[test]
    fn csv_enum_validation_and_dedup() {
        let parsed = parse_cluster_filters(
            Some("Exact, Upazila, Exact"),
            Some("crime,civic"),
            Some("news, opinion"),
            None,
            None,
            None,
            false,
            None,
            None,
            None,
            false,
            false,
            Some(75.5),
            Some(2),
            Some("local_only"),
            false,
            false,
            false,
            Some("bilingual"),
            Some("prothom_alo, daily_star, prothom_alo"),
            Some("  dhaka  "),
            Some("corroboration"),
        )
        .unwrap();

        assert_eq!(parsed.precisions, vec!["Exact", "Upazila"]);
        assert_eq!(parsed.categories, vec!["crime", "civic"]);
        assert_eq!(parsed.content_types, vec!["news", "opinion"]);
        assert_eq!(parsed.min_corroboration, Some(Decimal::from_str("75.5").unwrap()));
        assert_eq!(f64_to_corroboration_decimal(0.0), Decimal::ZERO);
        assert_eq!(
            f64_to_corroboration_decimal(75.5),
            Decimal::from_str("75.5").unwrap()
        );
        assert!(f64_to_corroboration_decimal(1e-29) > Decimal::ZERO);
        assert_eq!(parsed.min_sources, Some(2));
        assert_eq!(parsed.coverage_scope.as_deref(), Some("local_only"));
        assert_eq!(parsed.language.as_deref(), Some("bilingual"));
        assert_eq!(parsed.outlet_ids, vec!["prothom_alo", "daily_star"]);
        assert_eq!(parsed.q.as_deref(), Some("dhaka"));
        assert_eq!(parsed.sort.as_deref(), Some("corroboration"));
    }

    #[test]
    fn blank_and_invalid_csv_values_rejected() {
        let blank_prec = parse_cluster_filters(
            Some("   "),
            None, None, None, None, None, false, None, None, None, false, false, None, None, None,
            false, false, false, None, None, None, None,
        );
        assert_eq!(blank_prec.unwrap_err().code, "INVALID_PARAMETER");

        let bad_cat = parse_cluster_filters(
            None,
            Some("sports"),
            None, None, None, None, false, None, None, None, false, false, None, None, None,
            false, false, false, None, None, None, None,
        );
        assert_eq!(bad_cat.unwrap_err().code, "INVALID_PARAMETER");

        let empty_seg = parse_cluster_filters(
            None, None, None, None, None, None, false, None, None, None, false, false, None, None,
            None, false, false, false, None,
            Some("a,,b"),
            None, None,
        );
        assert_eq!(empty_seg.unwrap_err().code, "INVALID_PARAMETER");

        let blank_outlet = parse_cluster_filters(
            None, None, None, None, None, None, false, None, None, None, false, false, None, None,
            None, false, false, false, None,
            Some(""),
            None, None,
        );
        assert_eq!(blank_outlet.unwrap_err().code, "INVALID_PARAMETER");
    }

    #[test]
    fn numeric_and_single_enum_range_errors() {
        for bad_corr in [-0.1, 100.1, f64::NAN, f64::INFINITY] {
            let err = parse_cluster_filters(
                None, None, None, None, None, None, false, None, None, None, false, false,
                Some(bad_corr),
                None, None, false, false, false, None, None, None, None,
            )
            .unwrap_err();
            assert_eq!(err.code, "INVALID_PARAMETER");
        }

        for bad_src in [0, -5, 101] {
            let err = parse_cluster_filters(
                None, None, None, None, None, None, false, None, None, None, false, false, None,
                Some(bad_src),
                None, false, false, false, None, None, None, None,
            )
            .unwrap_err();
            assert_eq!(err.code, "INVALID_PARAMETER");
        }

        let err = parse_cluster_filters(
            None, None, None, None, None, None, false, None, None, None, false, false, None, None,
            Some("regional"),
            false, false, false, None, None, None, None,
        )
        .unwrap_err();
        assert_eq!(err.code, "INVALID_PARAMETER");
    }

    #[test]
    fn max_20_outlets_enforced() {
        let ok_csv = (1..=20)
            .map(|i| format!("outlet_{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let parsed = parse_cluster_filters(
            None, None, None, None, None, None, false, None, None, None, false, false, None, None,
            None, false, false, false, None,
            Some(&ok_csv),
            None, None,
        )
        .unwrap();
        assert_eq!(parsed.outlet_ids.len(), 20);

        let too_many_csv = (1..=21)
            .map(|i| format!("outlet_{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let err = parse_cluster_filters(
            None, None, None, None, None, None, false, None, None, None, false, false, None, None,
            None, false, false, false, None,
            Some(&too_many_csv),
            None, None,
        )
        .unwrap_err();
        assert_eq!(err.code, "INVALID_PARAMETER");
    }

    #[test]
    fn legacy_national_defaults_and_overrides() {
        let today = NaiveDate::from_ymd_opt(2026, 11, 26).unwrap();
        let (expected_start, expected_end) = bst_day_bounds(today);

        // precision=National with no date/from/to and !all_dates defaults to today BST and news.
        let national = parse_cluster_filters(
            Some("National"),
            None, None, None, None, None, false, None, None, None, false, false, None, None, None,
            false, false, false, None, None, None, None,
        )
        .unwrap();
        let (s, e, echo) = resolve_date_bounds(&national, today).unwrap();
        assert_eq!(s, Some(expected_start));
        assert_eq!(e, Some(expected_end));
        assert_eq!(echo, "2026-11-26");
        assert_eq!(effective_content_types(&national), vec!["news"]);

        // precision=National with explicit date keeps legacy content_type=["news"] default.
        let nat_date = parse_cluster_filters(
            Some("National"),
            None,
            None,
            Some("2026-11-20"),
            None, None, false, None, None, None, false, false, None, None, None, false, false,
            false, None, None, None, None,
        )
        .unwrap();
        assert_eq!(effective_content_types(&nat_date), vec!["news"]);

        // precision=National with all_dates=true drops both defaults.
        let nat_all = parse_cluster_filters(
            Some("National"),
            None, None, None, None, None, true, None, None, None, false, false, None, None, None,
            false, false, false, None, None, None, None,
        )
        .unwrap();
        let (s2, e2, echo2) = resolve_date_bounds(&nat_all, today).unwrap();
        assert_eq!((s2, e2, echo2.as_str()), (None, None, "2026-11-26"));
        assert!(effective_content_types(&nat_all).is_empty());

        // precision=National with explicit from drops content_type default.
        let nat_from = parse_cluster_filters(
            Some("National"),
            None,
            None,
            None,
            Some("2026-11-20"),
            None,
            false, None, None, None, false, false, None, None, None, false, false, false, None,
            None, None, None,
        )
        .unwrap();
        assert!(effective_content_types(&nat_from).is_empty());
    }

    #[test]
    fn date_range_errors_and_echo() {
        let today = NaiveDate::from_ymd_opt(2026, 11, 26).unwrap();

        let combined = parse_cluster_filters(
            None,
            None,
            None,
            Some("2026-11-20"),
            Some("2026-11-19"),
            None,
            false, None, None, None, false, false, None, None, None, false, false, false, None,
            None, None, None,
        )
        .unwrap();
        assert_eq!(
            resolve_date_bounds(&combined, today).unwrap_err().code,
            "INVALID_PARAMETER"
        );

        let inverted = parse_cluster_filters(
            None,
            None,
            None,
            None,
            Some("2026-11-25"),
            Some("2026-11-20"),
            false, None, None, None, false, false, None, None, None, false, false, false, None,
            None, None, None,
        )
        .unwrap();
        assert_eq!(
            resolve_date_bounds(&inverted, today).unwrap_err().code,
            "INVALID_PARAMETER"
        );

        let range = parse_cluster_filters(
            None,
            None,
            None,
            None,
            Some("2026-11-20"),
            Some("2026-11-22"),
            false, None, None, None, false, false, None, None, None, false, false, false, None,
            None, None, None,
        )
        .unwrap();
        let (s, e, echo) = resolve_date_bounds(&range, today).unwrap();
        assert_eq!(s, Some(bst_day_bounds(NaiveDate::from_ymd_opt(2026, 11, 20).unwrap()).0));
        assert_eq!(e, Some(bst_day_bounds(NaiveDate::from_ymd_opt(2026, 11, 22).unwrap()).1));
        assert_eq!(echo, "2026-11-22");
    }

    #[test]
    fn cache_key_is_canonical_across_csv_order() {
        let a = parse_cluster_filters(
            Some("Exact,Upazila"),
            Some("crime,civic"),
            None, None, None, None, false, None, None, None, false, false, None, None, None,
            false, false, false, None,
            Some("b,a"),
            None, None,
        )
        .unwrap();
        let b = parse_cluster_filters(
            Some("Upazila,Exact"),
            Some("civic,crime"),
            None, None, None, None, false, None, None, None, false, false, None, None, None,
            false, false, false, None,
            Some("a,b"),
            None, None,
        )
        .unwrap();
        assert_eq!(a.cache_key_string(), b.cache_key_string());
        assert_ne!(a.cache_key_string(), default_parse().cache_key_string());
    }
}
