use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::models::map_contract::{
    AlertCategory, AlertPriorityTier, DEFAULT_TIMEZONE, GEOJSON_FEATURE,
    GEOJSON_FEATURE_COLLECTION, GeoJsonPoint, LngLat,
};

pub const PIN_TYPE_ALERT: &str = "alert";
pub const OVERLAY_ALERTS: &str = "alerts";

fn default_pin_type_alert() -> String {
    PIN_TYPE_ALERT.to_string()
}

fn default_overlay_alerts() -> String {
    OVERLAY_ALERTS.to_string()
}

fn default_timezone() -> String {
    DEFAULT_TIMEZONE.to_string()
}

fn default_feature_type() -> String {
    GEOJSON_FEATURE.to_string()
}

fn default_feature_collection_type() -> String {
    GEOJSON_FEATURE_COLLECTION.to_string()
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertSeverity {
    Extreme,
    Severe,
    Moderate,
    Minor,
}

impl AlertSeverity {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Extreme => "extreme",
            Self::Severe => "severe",
            Self::Moderate => "moderate",
            Self::Minor => "minor",
        }
    }
}

impl fmt::Display for AlertSeverity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AlertSeverity {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "extreme" => Ok(Self::Extreme),
            "severe" => Ok(Self::Severe),
            "moderate" => Ok(Self::Moderate),
            "minor" => Ok(Self::Minor),
            _ => Err("invalid AlertSeverity"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertUrgency {
    Immediate,
    Expected,
    Future,
    Past,
    Unknown,
}

impl AlertUrgency {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Immediate => "immediate",
            Self::Expected => "expected",
            Self::Future => "future",
            Self::Past => "past",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for AlertUrgency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AlertUrgency {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "immediate" => Ok(Self::Immediate),
            "expected" => Ok(Self::Expected),
            "future" => Ok(Self::Future),
            "past" => Ok(Self::Past),
            "unknown" => Ok(Self::Unknown),
            _ => Err("invalid AlertUrgency"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertCertainty {
    Observed,
    Likely,
    Possible,
    Unlikely,
    Unknown,
}

impl AlertCertainty {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Observed => "observed",
            Self::Likely => "likely",
            Self::Possible => "possible",
            Self::Unlikely => "unlikely",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for AlertCertainty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AlertCertainty {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "observed" => Ok(Self::Observed),
            "likely" => Ok(Self::Likely),
            "possible" => Ok(Self::Possible),
            "unlikely" => Ok(Self::Unlikely),
            "unknown" => Ok(Self::Unknown),
            _ => Err("invalid AlertCertainty"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum AlertLocationPrecision {
    Exact,
    #[serde(rename = "District-wide")]
    DistrictWide,
    National,
}

impl AlertLocationPrecision {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "Exact",
            Self::DistrictWide => "District-wide",
            Self::National => "National",
        }
    }
}

impl fmt::Display for AlertLocationPrecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AlertLocationPrecision {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "Exact" => Ok(Self::Exact),
            "District-wide" => Ok(Self::DistrictWide),
            "National" => Ok(Self::National),
            _ => Err("invalid AlertLocationPrecision"),
        }
    }
}

/// GeoJSON Feature properties for a localized official alert pin on the Map.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertPinProperties {
    pub id: String,
    #[serde(default = "default_pin_type_alert")]
    pub pin_type: String,
    pub source_id: String,
    pub agency_en: String,
    pub agency_bn: String,
    pub alert_category: AlertCategory,
    pub severity: AlertSeverity,
    pub urgency: AlertUrgency,
    pub certainty: AlertCertainty,
    pub is_high_priority: bool,
    pub priority_tier: AlertPriorityTier,
    pub district_id: Option<String>,
    pub affected_district_ids: Vec<String>,
    pub location_precision: AlertLocationPrecision,
    pub issued_at: String,
    pub issued_at_epoch: i64,
    pub expires_at: Option<String>,
    pub headline_en: String,
    pub headline_bn: String,
}

/// GeoJSON Feature for `GET /api/v1/pins?overlay=alerts`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlertPinFeature {
    #[serde(rename = "type", default = "default_feature_type")]
    pub r#type: String,
    pub id: String,
    pub geometry: GeoJsonPoint,
    pub properties: AlertPinProperties,
}

/// Metadata block for the official alerts GeoJSON FeatureCollection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertOverlayMetadata {
    #[serde(default = "default_overlay_alerts")]
    pub overlay: String,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default = "default_true")]
    pub high_priority_only: bool,
    pub total_count: i64,
}

/// Response model for `GET /api/v1/pins?overlay=alerts`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlertOverlayFeatureCollection {
    #[serde(rename = "type", default = "default_feature_collection_type")]
    pub r#type: String,
    pub metadata: AlertOverlayMetadata,
    pub features: Vec<AlertPinFeature>,
}

/// Detailed alert payload for `GET /api/v1/alerts` and `GET /api/v1/alerts/{alert_id}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlertDetail {
    pub id: String,
    #[serde(default = "default_pin_type_alert")]
    pub pin_type: String,
    pub source_id: String,
    pub external_id: String,
    pub source_name_en: String,
    pub source_name_bn: String,
    pub agency_en: String,
    pub agency_bn: String,
    pub domain: String,
    pub priority_tier: AlertPriorityTier,
    pub alert_category: AlertCategory,
    pub severity: AlertSeverity,
    pub urgency: AlertUrgency,
    pub certainty: AlertCertainty,
    pub is_high_priority: bool,
    pub headline_en: String,
    pub headline_bn: String,
    pub summary_en: String,
    pub summary_bn: String,
    pub instruction_en: Option<String>,
    pub instruction_bn: Option<String>,
    pub source_url: Option<String>,
    pub primary_district_id: Option<String>,
    pub affected_district_ids: Vec<String>,
    pub location_precision: AlertLocationPrecision,
    pub coordinates: Option<LngLat>,
    pub issued_at: String,
    pub issued_at_epoch: i64,
    pub expires_at: Option<String>,
    pub is_active: bool,
    pub updated_at: String,
}

/// Response envelope for `GET /api/v1/alerts`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlertListResponse {
    #[serde(default = "default_timezone")]
    pub timezone: String,
    pub total_count: i64,
    pub items: Vec<AlertDetail>,
}

/// SSE payload for `alert_upserted` events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlertUpsertedPayload {
    pub id: String,
    pub source_id: String,
    pub external_id: String,
    pub alert_category: AlertCategory,
    pub severity: AlertSeverity,
    pub urgency: AlertUrgency,
    pub certainty: AlertCertainty,
    pub is_high_priority: bool,
    pub headline_en: String,
    pub headline_bn: String,
    pub summary_en: String,
    pub summary_bn: String,
    pub instruction_en: Option<String>,
    pub instruction_bn: Option<String>,
    pub source_url: Option<String>,
    pub district_id: Option<String>,
    pub affected_district_ids: Vec<String>,
    pub location_precision: AlertLocationPrecision,
    pub coordinates: Option<LngLat>,
    pub issued_at: String,
    pub expires_at: Option<String>,
    pub is_active: bool,
}

/// SSE payload for `alert_expired` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlertExpiredPayload {
    pub id: String,
    pub source_id: String,
    pub alert_category: AlertCategory,
    pub severity: AlertSeverity,
    pub is_high_priority: bool,
    pub district_id: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alert_enum_wire_representations() {
        assert_eq!(
            serde_json::to_value(AlertLocationPrecision::DistrictWide).unwrap(),
            "District-wide"
        );
        assert_eq!(
            serde_json::to_value(AlertSeverity::Extreme).unwrap(),
            "extreme"
        );
        assert_eq!(
            serde_json::to_value(AlertUrgency::Immediate).unwrap(),
            "immediate"
        );
        assert_eq!(
            serde_json::to_value(AlertCertainty::Observed).unwrap(),
            "observed"
        );
    }
}
