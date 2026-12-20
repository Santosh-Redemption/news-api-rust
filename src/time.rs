use std::sync::LazyLock;

use chrono::{DateTime, Datelike, Duration, FixedOffset, NaiveDate, TimeZone, Timelike, Utc};
use regex::Regex;
use uuid::Uuid;

use crate::error::ApiError;

/// Fixed Asia/Dhaka offset (+06:00). Bangladesh does not observe DST.
pub const BST_OFFSET_SECS: i32 = 6 * 3600;

static DATE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\d{4}-\d{2}-\d{2}$").expect("valid date regex"));

/// Return the fixed `Asia/Dhaka` (+06:00) offset.
#[inline]
pub fn bst() -> FixedOffset {
    FixedOffset::east_opt(BST_OFFSET_SECS).expect("valid +06:00 offset")
}

/// Return the current calendar date in `Asia/Dhaka` (+06:00).
pub fn today_bst() -> NaiveDate {
    Utc::now().with_timezone(&bst()).date_naive()
}

/// Format current time in `Asia/Dhaka` ISO 8601 at second precision.
pub fn now_bst_iso() -> String {
    to_bst_iso(Utc::now())
}

/// Parse a strict `YYYY-MM-DD` date string or return `400 INVALID_DATE`.
pub fn parse_bst_date(raw: Option<&str>, default_today: bool) -> Result<Option<NaiveDate>, ApiError> {
    let Some(raw_val) = raw else {
        return Ok(if default_today {
            Some(today_bst())
        } else {
            None
        });
    };
    let cleaned = raw_val.trim();
    if !DATE_RE.is_match(cleaned) {
        return Err(ApiError::invalid_date(format!(
            "Invalid date '{raw_val}'. Expected YYYY-MM-DD in Asia/Dhaka."
        )));
    }
    let parsed = NaiveDate::parse_from_str(cleaned, "%Y-%m-%d").map_err(|_| {
        ApiError::invalid_date(format!(
            "Invalid calendar date '{raw_val}'. Expected YYYY-MM-DD."
        ))
    })?;
    if parsed.year() < 1 {
        return Err(ApiError::invalid_date(format!(
            "Invalid calendar date '{raw_val}'. Expected YYYY-MM-DD."
        )));
    }
    Ok(Some(parsed))
}

/// Return `[day_start, day_end)` UTC instants for a BST calendar day.
pub fn bst_day_bounds(d: NaiveDate) -> (DateTime<Utc>, DateTime<Utc>) {
    let offset = bst();
    let naive_start = d.and_hms_opt(0, 0, 0).expect("valid midnight");
    let start = offset
        .from_local_datetime(&naive_start)
        .single()
        .expect("fixed offset has no DST ambiguity")
        .with_timezone(&Utc);
    let end = start + Duration::days(1);
    (start, end)
}

/// Format a timestamp in `Asia/Dhaka` ISO 8601 (+06:00) at second precision.
pub fn to_bst_iso(dt: DateTime<Utc>) -> String {
    dt.with_timezone(&bst())
        .format("%Y-%m-%dT%H:%M:%S+06:00")
        .to_string()
}

/// Convert a timestamp to integer Unix epoch seconds.
#[inline]
pub fn to_epoch(dt: DateTime<Utc>) -> i64 {
    dt.timestamp()
}

/// Parse a UUID string strictly (no surrounding whitespace) or return `400 INVALID_ID`.
pub fn parse_uuid(raw: &str) -> Result<Uuid, ApiError> {
    Uuid::parse_str(raw).map_err(|_| ApiError::invalid_id(format!("Invalid UUID '{raw}'.")))
}

/// Format an optional raw ISO timestamp string (e.g. from stored evidence JSON) in BST ISO.
/// Falls back to the raw string if parsing fails.
pub fn format_evidence_time(raw: &str) -> String {
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return to_bst_iso(dt.with_timezone(&Utc));
    }
    if raw.contains(' ') {
        let normalized = raw.replacen(' ', "T", 1);
        if let Ok(dt) = DateTime::parse_from_rfc3339(&normalized) {
            return to_bst_iso(dt.with_timezone(&Utc));
        }
    }
    let offset = bst();
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(raw, fmt)
            && naive.year() >= 1
            && let Some(local) = offset.from_local_datetime(&naive).single()
        {
            return to_bst_iso(local.with_timezone(&Utc));
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(raw, "%Y-%m-%d")
        && date.year() >= 1
        && let Some(naive) = date.and_hms_opt(0, 0, 0)
        && let Some(local) = offset.from_local_datetime(&naive).single()
    {
        return to_bst_iso(local.with_timezone(&Utc));
    }
    raw.to_owned()
}

/// Compute `Asia/Dhaka` affected dates, adding `D+1` whenever BST hour >= 22.
/// Mirrors `News/backend/app/pipeline/alerts/news_extractor.py::_compute_affected_dates`.
pub fn compute_affected_dates(timestamps: &[Option<DateTime<Utc>>]) -> Vec<String> {
    let offset = bst();
    let mut dates = Vec::new();
    for ts in timestamps.iter().flatten() {
        let dt_bst = ts.with_timezone(&offset);
        let d_str = dt_bst.format("%Y-%m-%d").to_string();
        if !dates.contains(&d_str) {
            dates.push(d_str);
        }
        if dt_bst.hour() >= 22 {
            let next_str = (dt_bst.date_naive() + Duration::days(1))
                .format("%Y-%m-%d")
                .to_string();
            if !dates.contains(&next_str) {
                dates.push(next_str);
            }
        }
    }
    dates
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_bst_iso_second_precision() {
        let dt = DateTime::parse_from_rfc3339("2026-11-26T04:15:30.789Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(to_bst_iso(dt), "2026-11-26T10:15:30+06:00");
        assert_eq!(to_epoch(dt), 1_795_666_530);
    }

    #[test]
    fn parses_strict_bst_dates() {
        let d = parse_bst_date(Some("2026-11-26"), false)
            .unwrap()
            .expect("date");
        assert_eq!(d.to_string(), "2026-11-26");
        assert_eq!(parse_bst_date(None, false).unwrap(), None);
        assert!(parse_bst_date(None, true).unwrap().is_some());
        assert_eq!(parse_bst_date(Some("2026-1-1"), false).unwrap_err().code, "INVALID_DATE");
        assert_eq!(parse_bst_date(Some("2026-02-30"), false).unwrap_err().code, "INVALID_DATE");
        assert_eq!(parse_bst_date(Some("0000-01-01"), false).unwrap_err().code, "INVALID_DATE");
    }

    #[test]
    fn bst_day_bounds_match_plus_06() {
        let d = NaiveDate::from_ymd_opt(2026, 11, 26).unwrap();
        let (start, end) = bst_day_bounds(d);
        assert_eq!(start.to_rfc3339(), "2026-11-25T18:00:00+00:00");
        assert_eq!(end.to_rfc3339(), "2026-11-26T18:00:00+00:00");
    }

    #[test]
    fn affected_dates_adds_next_day_at_hour_22_or_later() {
        // 2026-11-26 15:59 UTC = 21:59 BST -> only 2026-11-26
        let before = DateTime::parse_from_rfc3339("2026-11-26T15:59:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(compute_affected_dates(&[Some(before)]), vec!["2026-11-26"]);

        // 2026-11-26 16:00 UTC = 22:00 BST -> 2026-11-26 and 2026-11-27
        let at_22 = DateTime::parse_from_rfc3339("2026-11-26T16:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            compute_affected_dates(&[Some(at_22), None, Some(before)]),
            vec!["2026-11-26", "2026-11-27"]
        );
    }

    #[test]
    fn parses_uuid_strictly() {
        assert!(parse_uuid("550e8400-e29b-41d4-a716-446655440000").is_ok());
        assert_eq!(parse_uuid("not-a-uuid").unwrap_err().code, "INVALID_ID");
        assert_eq!(
            parse_uuid(" 550e8400-e29b-41d4-a716-446655440000 ")
                .unwrap_err()
                .code,
            "INVALID_ID"
        );
    }

    #[test]
    fn formats_evidence_time_variants() {
        assert_eq!(
            format_evidence_time("2026-11-26 04:15:30+00:00"),
            "2026-11-26T10:15:30+06:00"
        );
        assert_eq!(
            format_evidence_time("2026-11-26T10:15:30.123456"),
            "2026-11-26T10:15:30+06:00"
        );
        assert_eq!(
            format_evidence_time("2026-11-26 10:15:30.5"),
            "2026-11-26T10:15:30+06:00"
        );
        assert_eq!(
            format_evidence_time("2026-11-26"),
            "2026-11-26T00:00:00+06:00"
        );
        assert_eq!(format_evidence_time("not-a-time"), "not-a-time");
    }
}
