use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// Geographic point coordinates in `[longitude, latitude]` (SRID 4326).
pub type LngLat = [f64; 2];

/// Official alert source priority tier (`1 | 2 | 3`).
pub type AlertPriorityTier = i16;

pub const DEFAULT_TIMEZONE: &str = "Asia/Dhaka";
pub const PIN_TYPE_NEWS: &str = "news";
pub const OVERLAY_NEWS: &str = "news";
pub const GEOJSON_POINT: &str = "Point";
pub const GEOJSON_FEATURE: &str = "Feature";
pub const GEOJSON_FEATURE_COLLECTION: &str = "FeatureCollection";

fn default_pin_type_news() -> String {
    PIN_TYPE_NEWS.to_string()
}

fn default_overlay_news() -> String {
    OVERLAY_NEWS.to_string()
}

fn default_timezone() -> String {
    DEFAULT_TIMEZONE.to_string()
}

fn default_point_type() -> String {
    GEOJSON_POINT.to_string()
}

fn default_feature_type() -> String {
    GEOJSON_FEATURE.to_string()
}

fn default_feature_collection_type() -> String {
    GEOJSON_FEATURE_COLLECTION.to_string()
}

fn default_window_minutes() -> i32 {
    60
}

fn default_include_mentioned_districts() -> bool {
    true
}

fn default_search_limit() -> i32 {
    5
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NewsCategory {
    Transport,
    WeatherDisaster,
    Civic,
    Crime,
    Economy,
    Politics,
    Health,
    Education,
    Other,
}

impl NewsCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Transport => "transport",
            Self::WeatherDisaster => "weather_disaster",
            Self::Civic => "civic",
            Self::Crime => "crime",
            Self::Economy => "economy",
            Self::Politics => "politics",
            Self::Health => "health",
            Self::Education => "education",
            Self::Other => "other",
        }
    }
}

impl fmt::Display for NewsCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NewsCategory {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "transport" => Ok(Self::Transport),
            "weather_disaster" => Ok(Self::WeatherDisaster),
            "civic" => Ok(Self::Civic),
            "crime" => Ok(Self::Crime),
            "economy" => Ok(Self::Economy),
            "politics" => Ok(Self::Politics),
            "health" => Ok(Self::Health),
            "education" => Ok(Self::Education),
            "other" => Ok(Self::Other),
            _ => Err("invalid NewsCategory"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum LocalizedPrecision {
    Exact,
    Upazila,
    #[serde(rename = "District-wide")]
    DistrictWide,
}

impl LocalizedPrecision {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "Exact",
            Self::Upazila => "Upazila",
            Self::DistrictWide => "District-wide",
        }
    }
}

impl fmt::Display for LocalizedPrecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LocalizedPrecision {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "Exact" => Ok(Self::Exact),
            "Upazila" => Ok(Self::Upazila),
            "District-wide" => Ok(Self::DistrictWide),
            _ => Err("invalid LocalizedPrecision"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum LocationPrecision {
    Exact,
    Upazila,
    #[serde(rename = "District-wide")]
    DistrictWide,
    National,
}

impl LocationPrecision {
    pub const ALL: [Self; 4] = [
        Self::Exact,
        Self::Upazila,
        Self::DistrictWide,
        Self::National,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "Exact",
            Self::Upazila => "Upazila",
            Self::DistrictWide => "District-wide",
            Self::National => "National",
        }
    }
}

impl fmt::Display for LocationPrecision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LocationPrecision {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "Exact" => Ok(Self::Exact),
            "Upazila" => Ok(Self::Upazila),
            "District-wide" => Ok(Self::DistrictWide),
            "National" => Ok(Self::National),
            _ => Err("invalid LocationPrecision"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventTimeConfidence {
    High,
    Medium,
    Fallback,
}

impl EventTimeConfidence {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::High => "high",
            Self::Medium => "medium",
            Self::Fallback => "fallback",
        }
    }
}

impl fmt::Display for EventTimeConfidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EventTimeConfidence {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "high" => Ok(Self::High),
            "medium" => Ok(Self::Medium),
            "fallback" => Ok(Self::Fallback),
            _ => Err("invalid EventTimeConfidence"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutletScope {
    International,
    National,
    Local,
}

impl OutletScope {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::International => "international",
            Self::National => "national",
            Self::Local => "local",
        }
    }
}

impl fmt::Display for OutletScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for OutletScope {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "international" => Ok(Self::International),
            "national" => Ok(Self::National),
            "local" => Ok(Self::Local),
            _ => Err("invalid OutletScope"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LanguageCode {
    Bn,
    En,
}

impl LanguageCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bn => "bn",
            Self::En => "en",
        }
    }
}

impl fmt::Display for LanguageCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for LanguageCode {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "bn" => Ok(Self::Bn),
            "en" => Ok(Self::En),
            _ => Err("invalid LanguageCode"),
        }
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum NewsSearchSort {
    #[default]
    Relevance,
    Recent,
}

impl NewsSearchSort {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Relevance => "relevance",
            Self::Recent => "recent",
        }
    }
}

impl fmt::Display for NewsSearchSort {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for NewsSearchSort {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "relevance" => Ok(Self::Relevance),
            "recent" => Ok(Self::Recent),
            _ => Err("invalid NewsSearchSort"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NewsSearchRetrievalMode {
    LexicalHybrid,
    DenseHybrid,
    LexicalFallback,
}

impl NewsSearchRetrievalMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LexicalHybrid => "lexical_hybrid",
            Self::DenseHybrid => "dense_hybrid",
            Self::LexicalFallback => "lexical_fallback",
        }
    }
}

impl fmt::Display for NewsSearchRetrievalMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DevelopingEventStatus {
    Developing,
    Monitoring,
    Resolved,
    Archived,
}

impl DevelopingEventStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Developing => "developing",
            Self::Monitoring => "monitoring",
            Self::Resolved => "resolved",
            Self::Archived => "archived",
        }
    }
}

impl fmt::Display for DevelopingEventStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for DevelopingEventStatus {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "developing" => Ok(Self::Developing),
            "monitoring" => Ok(Self::Monitoring),
            "resolved" => Ok(Self::Resolved),
            "archived" => Ok(Self::Archived),
            _ => Err("invalid DevelopingEventStatus"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DevelopingEventTier {
    Crisis,
    Trending,
}

impl DevelopingEventTier {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Crisis => "crisis",
            Self::Trending => "trending",
        }
    }
}

impl fmt::Display for DevelopingEventTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for DevelopingEventTier {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "crisis" => Ok(Self::Crisis),
            "trending" => Ok(Self::Trending),
            _ => Err("invalid DevelopingEventTier"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertCategory {
    WeatherCyclone,
    Flood,
    Earthquake,
    Agriculture,
    Health,
    Cyber,
    Power,
    Transport,
    FactCheck,
    Unrest,
    LawEnforcement,
    MultiHazard,
}

impl AlertCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WeatherCyclone => "weather_cyclone",
            Self::Flood => "flood",
            Self::Earthquake => "earthquake",
            Self::Agriculture => "agriculture",
            Self::Health => "health",
            Self::Cyber => "cyber",
            Self::Power => "power",
            Self::Transport => "transport",
            Self::FactCheck => "fact_check",
            Self::Unrest => "unrest",
            Self::LawEnforcement => "law_enforcement",
            Self::MultiHazard => "multi_hazard",
        }
    }
}

impl fmt::Display for AlertCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AlertCategory {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "weather_cyclone" => Ok(Self::WeatherCyclone),
            "flood" => Ok(Self::Flood),
            "earthquake" => Ok(Self::Earthquake),
            "agriculture" => Ok(Self::Agriculture),
            "health" => Ok(Self::Health),
            "cyber" => Ok(Self::Cyber),
            "power" => Ok(Self::Power),
            "transport" => Ok(Self::Transport),
            "fact_check" => Ok(Self::FactCheck),
            "unrest" => Ok(Self::Unrest),
            "law_enforcement" => Ok(Self::LawEnforcement),
            "multi_hazard" => Ok(Self::MultiHazard),
            _ => Err("invalid AlertCategory"),
        }
    }
}

/// GeoJSON Feature properties for a localized news pin on the Map time-bar.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsPinProperties {
    pub id: String,
    #[serde(default = "default_pin_type_news")]
    pub pin_type: String,
    pub district_id: String,
    pub upazila_id: Option<String>,
    pub location_precision: LocalizedPrecision,
    pub corroboration_index: f64,
    pub category: NewsCategory,
    pub is_travel_alert: bool,
    pub event_time: String,
    pub event_time_epoch: i64,
    pub headline_en: String,
    pub headline_bn: String,
}

/// GeoJSON Point geometry in `[longitude, latitude]` (SRID 4326).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GeoJsonPoint {
    #[serde(rename = "type", default = "default_point_type")]
    pub r#type: String,
    pub coordinates: LngLat,
}

impl GeoJsonPoint {
    pub fn new(lng: f64, lat: f64) -> Self {
        Self {
            r#type: GEOJSON_POINT.to_string(),
            coordinates: [lng, lat],
        }
    }
}

/// GeoJSON Feature for `GET /api/v1/pins` and SSE `cluster_upserted` events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsPinFeature {
    #[serde(rename = "type", default = "default_feature_type")]
    pub r#type: String,
    pub id: String,
    pub geometry: GeoJsonPoint,
    pub properties: NewsPinProperties,
}

/// Metadata block for the 24h BST `day_slice` GeoJSON FeatureCollection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewsDaySliceMetadata {
    #[serde(default = "default_overlay_news")]
    pub overlay: String,
    pub date: String,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    #[serde(default = "default_window_minutes")]
    pub window_default_minutes: i32,
    #[serde(default = "default_window_minutes")]
    pub decay_tail_minutes: i32,
    pub lookback_start_epoch: i64,
}

/// Response model for `GET /api/v1/pins?overlay=news&mode=day_slice`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsDaySliceFeatureCollection {
    #[serde(rename = "type", default = "default_feature_collection_type")]
    pub r#type: String,
    pub metadata: NewsDaySliceMetadata,
    pub features: Vec<NewsPinFeature>,
}

/// Source scope counts and wire-duplicate summary for a cluster.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CoverageBreakdown {
    pub international_count: i32,
    pub national_count: i32,
    pub local_count: i32,
    pub unique_original_count: i32,
    pub syndicated_duplicate_count: i32,
}

/// Structured claim-to-outlet attribution without internal evidence quotes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactAttribution {
    pub claim_en: String,
    pub claim_bn: String,
    pub outlet_ids: Vec<String>,
}

/// Outbound original article source entry in `NewsPinDetail`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArticleSource {
    pub outlet_id: String,
    pub outlet_name_en: String,
    pub outlet_name_bn: String,
    pub outlet_scope: OutletScope,
    pub language: LanguageCode,
    pub is_wire_duplicate: bool,
    pub title: String,
    pub url: String,
    pub published_time: String,
}

/// Detailed cluster payload for `GET /api/v1/pins/news/{id}` and cluster lists.
///
/// The three `developing_event_*` keys are omitted when `None`; callers must
/// ensure all three are `None` whenever `developing_event_id` is `None`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsPinDetail {
    pub id: String,
    #[serde(default = "default_pin_type_news")]
    pub pin_type: String,
    pub district_id: Option<String>,
    pub district_name_en: Option<String>,
    pub district_name_bn: Option<String>,
    pub upazila_id: Option<String>,
    pub upazila_name_en: Option<String>,
    pub upazila_name_bn: Option<String>,
    pub locality_name_en: Option<String>,
    pub locality_name_bn: Option<String>,
    pub location_precision: LocationPrecision,
    pub resolved_landmark: Option<String>,
    pub coordinates: Option<LngLat>,
    pub category: NewsCategory,
    pub subcategory: Option<String>,
    pub is_travel_alert: bool,
    pub event_time: String,
    pub event_time_epoch: i64,
    pub event_time_confidence: EventTimeConfidence,
    pub event_time_evidence: Option<String>,
    pub published_time: String,
    pub headline_en: String,
    pub headline_bn: String,
    pub summary_en: String,
    pub summary_bn: String,
    pub corroboration_index: f64,
    pub coverage_breakdown: CoverageBreakdown,
    pub fact_attributions: Vec<FactAttribution>,
    pub sources: Vec<ArticleSource>,
    pub portal_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub developing_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub developing_event_title_en: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub developing_event_title_bn: Option<String>,
}

impl NewsPinDetail {
    /// Ensure title fields are cleared when no developing event is attached.
    pub fn normalize_developing_event_fields(&mut self) {
        if self.developing_event_id.is_none() {
            self.developing_event_title_en = None;
            self.developing_event_title_bn = None;
        }
    }
}

/// Paginated response envelope for `GET /api/v1/news/clusters`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsClusterListResponse {
    pub date: String,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    pub total_count: i64,
    pub next_cursor: Option<String>,
    pub items: Vec<NewsPinDetail>,
}

/// SSE payload for `cluster_removed` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterRemovedPayload {
    pub id: String,
    pub merged_into_id: Option<String>,
    pub date: String,
}

/// Normalized query parameters echoed by `GET /api/v1/news/search`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsSearchEcho {
    pub q: String,
    pub q_alt: Option<String>,
    pub lang: LanguageCode,
    pub division_id: Option<String>,
    pub district_id: Option<String>,
    #[serde(default = "default_include_mentioned_districts")]
    pub include_mentioned_districts: bool,
    pub upazila_id: Option<String>,
    pub category: Vec<NewsCategory>,
    #[serde(rename = "from")]
    pub from_date: String,
    pub to: String,
    pub precision: Vec<LocationPrecision>,
    pub min_corroboration: Option<f64>,
    #[serde(default)]
    pub travel_alerts_only: bool,
    #[serde(default)]
    pub include_claims: bool,
    #[serde(default)]
    pub sort: NewsSearchSort,
    #[serde(default = "default_search_limit")]
    pub limit: i32,
}

/// Single search hit returned by `GET /api/v1/news/search`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsSearchItem {
    pub id: String,
    #[serde(default = "default_pin_type_news")]
    pub pin_type: String,
    pub district_id: Option<String>,
    pub district_name_en: Option<String>,
    pub district_name_bn: Option<String>,
    pub upazila_id: Option<String>,
    pub upazila_name_en: Option<String>,
    pub upazila_name_bn: Option<String>,
    pub locality_name_en: Option<String>,
    pub locality_name_bn: Option<String>,
    pub location_precision: LocationPrecision,
    pub resolved_landmark: Option<String>,
    pub coordinates: Option<LngLat>,
    pub category: NewsCategory,
    pub subcategory: Option<String>,
    pub is_travel_alert: bool,
    pub event_time: String,
    pub event_time_epoch: i64,
    pub event_time_confidence: EventTimeConfidence,
    pub event_time_evidence: Option<String>,
    pub published_time: String,
    pub headline_en: String,
    pub headline_bn: String,
    pub summary_en: String,
    pub summary_bn: String,
    pub corroboration_index: f64,
    pub coverage_breakdown: CoverageBreakdown,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fact_attributions: Option<Vec<FactAttribution>>,
    pub sources: Vec<ArticleSource>,
    pub portal_url: String,
    pub cluster_languages: Vec<LanguageCode>,
    pub score: f64,
}

/// Response envelope for `GET /api/v1/news/search`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsSearchResponse {
    pub query: NewsSearchEcho,
    #[serde(default = "default_timezone")]
    pub timezone: String,
    pub retrieval_mode: NewsSearchRetrievalMode,
    pub total_count: i64,
    pub items: Vec<NewsSearchItem>,
}

/// Compact step preview embedded in `DevelopingEventSummary.recent_steps`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DevelopingEventStepPreview {
    pub cluster_id: String,
    pub step_no: i32,
    pub day_number: i32,
    pub bst_date: String,
    pub headline_en: String,
    pub headline_bn: String,
    pub location_precision: LocationPrecision,
    pub district_name_en: Option<String>,
    pub district_name_bn: Option<String>,
    pub original_sources_count: i32,
    pub corroboration_index: f64,
}

/// Summary dossier for an active or archived Developing Event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DevelopingEventSummary {
    pub id: String,
    pub status: DevelopingEventStatus,
    pub sensitivity_tier: DevelopingEventTier,
    pub is_pinned_spotlight: bool,
    pub primary_category: NewsCategory,
    pub alert_category: Option<AlertCategory>,
    pub title_en: String,
    pub title_bn: String,
    pub situation_summary_en: String,
    pub situation_summary_bn: String,
    pub primary_district_id: Option<String>,
    pub primary_district_name_en: Option<String>,
    pub primary_district_name_bn: Option<String>,
    pub affected_district_ids: Vec<String>,
    pub cluster_count: i32,
    pub distinct_bst_days: i32,
    pub unique_original_sources_count: i32,
    pub coverage_breakdown: CoverageBreakdown,
    pub max_corroboration_index: f64,
    pub spotlight_score: f64,
    pub started_at: String,
    pub started_at_epoch: i64,
    pub last_development_at: String,
    pub last_development_at_epoch: i64,
    pub recent_steps: Vec<DevelopingEventStepPreview>,
    pub sources: Vec<ArticleSource>,
    pub portal_url: String,
}

/// Response envelope for `GET /api/v1/news/events`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DevelopingEventListResponse {
    #[serde(default = "default_timezone")]
    pub timezone: String,
    pub generated_at: String,
    pub spotlight_event: Option<DevelopingEventSummary>,
    pub other_active_events: Vec<DevelopingEventSummary>,
    pub recent_events: Vec<DevelopingEventSummary>,
}

/// Single chronological cluster step in `DevelopingEventDetail.developments`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DevelopingEventDevelopmentItem {
    pub step_no: i32,
    pub day_number: i32,
    pub bst_date: String,
    pub cluster: NewsPinDetail,
}

/// Full chronological progression for `GET /api/v1/news/events/{id}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DevelopingEventDetail {
    #[serde(flatten)]
    pub summary: DevelopingEventSummary,
    pub fact_attributions: Vec<FactAttribution>,
    pub developments: Vec<DevelopingEventDevelopmentItem>,
}

/// SSE payload for `developing_event_retired` events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DevelopingEventRetiredPayload {
    pub id: String,
    pub status: DevelopingEventStatus,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn sample_pin_detail() -> NewsPinDetail {
        NewsPinDetail {
            id: "00000000-0000-0000-0000-000000000001".to_string(),
            pin_type: PIN_TYPE_NEWS.to_string(),
            district_id: Some("BD1326".to_string()),
            district_name_en: Some("Dhaka".to_string()),
            district_name_bn: None,
            upazila_id: None,
            upazila_name_en: None,
            upazila_name_bn: None,
            locality_name_en: None,
            locality_name_bn: None,
            location_precision: LocationPrecision::DistrictWide,
            resolved_landmark: None,
            coordinates: None,
            category: NewsCategory::WeatherDisaster,
            subcategory: None,
            is_travel_alert: false,
            event_time: "2026-05-01T12:00:00+06:00".to_string(),
            event_time_epoch: 1777615200,
            event_time_confidence: EventTimeConfidence::High,
            event_time_evidence: None,
            published_time: "2026-05-01T12:10:00+06:00".to_string(),
            headline_en: "Heavy rain".to_string(),
            headline_bn: "ভারী বৃষ্টি".to_string(),
            summary_en: "Rain summary".to_string(),
            summary_bn: "বৃষ্টির সারসংক্ষেপ".to_string(),
            corroboration_index: 50.0,
            coverage_breakdown: CoverageBreakdown::default(),
            fact_attributions: vec![],
            sources: vec![],
            portal_url: "https://example.com/clusters/1".to_string(),
            developing_event_id: None,
            developing_event_title_en: None,
            developing_event_title_bn: None,
        }
    }

    #[test]
    fn news_pin_detail_omits_developing_event_keys_when_none_and_keeps_other_nulls() {
        let mut detail = sample_pin_detail();
        let val: Value = serde_json::to_value(&detail).unwrap();
        let obj = val.as_object().unwrap();

        assert!(!obj.contains_key("developing_event_id"));
        assert!(!obj.contains_key("developing_event_title_en"));
        assert!(!obj.contains_key("developing_event_title_bn"));

        assert!(obj.contains_key("upazila_id") && obj["upazila_id"].is_null());
        assert!(obj.contains_key("coordinates") && obj["coordinates"].is_null());
        assert!(obj.contains_key("subcategory") && obj["subcategory"].is_null());
        assert!(obj.contains_key("resolved_landmark") && obj["resolved_landmark"].is_null());
        assert!(obj.contains_key("event_time_evidence") && obj["event_time_evidence"].is_null());
        assert!(obj.contains_key("district_name_bn") && obj["district_name_bn"].is_null());

        detail.developing_event_id = Some("00000000-0000-0000-0000-000000000002".to_string());
        detail.developing_event_title_en = Some("Storm Watch".to_string());
        detail.developing_event_title_bn = Some("ঝড় সতর্কতা".to_string());
        let with_ev: Value = serde_json::to_value(&detail).unwrap();
        assert_eq!(
            with_ev["developing_event_id"],
            "00000000-0000-0000-0000-000000000002"
        );
        assert_eq!(with_ev["developing_event_title_en"], "Storm Watch");
        assert_eq!(with_ev["developing_event_title_bn"], "ঝড় সতর্কতা");
    }

    #[test]
    fn news_search_item_omits_fact_attributions_when_none_and_emits_empty_array() {
        let mut item = NewsSearchItem {
            id: "id-1".to_string(),
            pin_type: PIN_TYPE_NEWS.to_string(),
            district_id: None,
            district_name_en: None,
            district_name_bn: None,
            upazila_id: None,
            upazila_name_en: None,
            upazila_name_bn: None,
            locality_name_en: None,
            locality_name_bn: None,
            location_precision: LocationPrecision::National,
            resolved_landmark: None,
            coordinates: None,
            category: NewsCategory::Civic,
            subcategory: None,
            is_travel_alert: false,
            event_time: "2026-05-01T12:00:00+06:00".to_string(),
            event_time_epoch: 1777615200,
            event_time_confidence: EventTimeConfidence::Fallback,
            event_time_evidence: None,
            published_time: "2026-05-01T12:00:00+06:00".to_string(),
            headline_en: "Test".to_string(),
            headline_bn: "পরীক্ষা".to_string(),
            summary_en: "Sum".to_string(),
            summary_bn: "সার".to_string(),
            corroboration_index: 12.5,
            coverage_breakdown: CoverageBreakdown::default(),
            fact_attributions: None,
            sources: vec![],
            portal_url: "https://example.com".to_string(),
            cluster_languages: vec![LanguageCode::Bn, LanguageCode::En],
            score: 0.75,
        };

        let omitted: Value = serde_json::to_value(&item).unwrap();
        assert!(!omitted.as_object().unwrap().contains_key("fact_attributions"));
        assert!(omitted.as_object().unwrap().contains_key("district_id"));
        assert!(omitted["district_id"].is_null());

        item.fact_attributions = Some(vec![]);
        let included: Value = serde_json::to_value(&item).unwrap();
        assert_eq!(included["fact_attributions"], serde_json::json!([]));
    }

    #[test]
    fn news_search_echo_serializes_from_date_as_from() {
        let echo = NewsSearchEcho {
            q: "rain".to_string(),
            q_alt: None,
            lang: LanguageCode::En,
            division_id: None,
            district_id: None,
            include_mentioned_districts: true,
            upazila_id: None,
            category: vec![NewsCategory::WeatherDisaster],
            from_date: "2026-05-01".to_string(),
            to: "2026-05-07".to_string(),
            precision: LocationPrecision::ALL.to_vec(),
            min_corroboration: None,
            travel_alerts_only: false,
            include_claims: false,
            sort: NewsSearchSort::Relevance,
            limit: 5,
        };

        let val: Value = serde_json::to_value(&echo).unwrap();
        assert_eq!(val["from"], "2026-05-01");
        assert!(val.get("from_date").is_none());

        let round_trip: NewsSearchEcho = serde_json::from_value(val).unwrap();
        assert_eq!(round_trip.from_date, "2026-05-01");
    }

    #[test]
    fn enum_wire_representations_match_python_contract() {
        assert_eq!(
            serde_json::to_value(LocalizedPrecision::DistrictWide).unwrap(),
            "District-wide"
        );
        assert_eq!(
            serde_json::to_value(LocationPrecision::DistrictWide).unwrap(),
            "District-wide"
        );
        assert_eq!(
            serde_json::to_value(NewsCategory::WeatherDisaster).unwrap(),
            "weather_disaster"
        );
        assert_eq!(
            serde_json::to_value(AlertCategory::LawEnforcement).unwrap(),
            "law_enforcement"
        );
        assert_eq!(
            serde_json::to_value(NewsSearchRetrievalMode::LexicalHybrid).unwrap(),
            "lexical_hybrid"
        );
        assert_eq!(
            serde_json::to_value(DevelopingEventStatus::Monitoring).unwrap(),
            "monitoring"
        );
        assert_eq!(
            serde_json::to_value(DevelopingEventTier::Crisis).unwrap(),
            "crisis"
        );
    }
}
