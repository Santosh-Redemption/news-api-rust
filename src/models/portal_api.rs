use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::models::map_contract::{
    CoverageBreakdown, DevelopingEventStatus, DevelopingEventTier, FactAttribution, LanguageCode,
    LocationPrecision, NewsPinDetail, OutletScope,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentType {
    News,
    Opinion,
    Editorial,
    Feature,
    Analysis,
}

impl ContentType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::News => "news",
            Self::Opinion => "opinion",
            Self::Editorial => "editorial",
            Self::Feature => "feature",
            Self::Analysis => "analysis",
        }
    }
}

impl fmt::Display for ContentType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ContentType {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "news" => Ok(Self::News),
            "opinion" => Ok(Self::Opinion),
            "editorial" => Ok(Self::Editorial),
            "feature" => Ok(Self::Feature),
            "analysis" => Ok(Self::Analysis),
            _ => Err("invalid ContentType"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterLanguage {
    Bn,
    En,
    Bilingual,
}

impl FilterLanguage {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bn => "bn",
            Self::En => "en",
            Self::Bilingual => "bilingual",
        }
    }
}

impl fmt::Display for FilterLanguage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FilterLanguage {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "bn" => Ok(Self::Bn),
            "en" => Ok(Self::En),
            "bilingual" => Ok(Self::Bilingual),
            _ => Err("invalid FilterLanguage"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoverageScopeFilter {
    International,
    National,
    Local,
    LocalOnly,
}

impl CoverageScopeFilter {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::International => "international",
            Self::National => "national",
            Self::Local => "local",
            Self::LocalOnly => "local_only",
        }
    }
}

impl fmt::Display for CoverageScopeFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CoverageScopeFilter {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "international" => Ok(Self::International),
            "national" => Ok(Self::National),
            "local" => Ok(Self::Local),
            "local_only" => Ok(Self::LocalOnly),
            _ => Err("invalid CoverageScopeFilter"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterSortMode {
    Newest,
    Oldest,
    Corroboration,
    Sources,
    Relevance,
}

impl ClusterSortMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Newest => "newest",
            Self::Oldest => "oldest",
            Self::Corroboration => "corroboration",
            Self::Sources => "sources",
            Self::Relevance => "relevance",
        }
    }
}

impl fmt::Display for ClusterSortMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ClusterSortMode {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "newest" => Ok(Self::Newest),
            "oldest" => Ok(Self::Oldest),
            "corroboration" => Ok(Self::Corroboration),
            "sources" => Ok(Self::Sources),
            "relevance" => Ok(Self::Relevance),
            _ => Err("invalid ClusterSortMode"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpazilaType {
    Upazila,
    CityCorporation,
}

impl UpazilaType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Upazila => "upazila",
            Self::CityCorporation => "city_corporation",
        }
    }
}

impl fmt::Display for UpazilaType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for UpazilaType {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "upazila" => Ok(Self::Upazila),
            "city_corporation" => Ok(Self::CityCorporation),
            _ => Err("invalid UpazilaType"),
        }
    }
}

/// Verbatim quote provenance backing a claim in a cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceEvidenceQuote {
    pub article_id: String,
    pub outlet_id: String,
    pub outlet_name_en: String,
    pub outlet_name_bn: String,
    pub outlet_scope: OutletScope,
    pub verbatim_quote: String,
    pub article_url: String,
    pub published_time: String,
}

/// Fact attribution with full verbatim evidence quotes for Portal Traceback.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceFactAttribution {
    pub claim_en: String,
    pub claim_bn: String,
    pub outlet_ids: Vec<String>,
    pub evidence: Vec<TraceEvidenceQuote>,
}

/// Append-only revision snapshot in `ClusterTraceResponse`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterRevisionItem {
    pub revision_no: i32,
    pub created_at: String,
    pub trigger_article_ids: Vec<String>,
    pub what_changed_en: String,
    pub what_changed_bn: String,
    pub headline_en: String,
    pub headline_bn: String,
    pub summary_en: String,
    pub summary_bn: String,
    pub corroboration_index: f64,
    pub coverage_breakdown: CoverageBreakdown,
    pub fact_attributions: Vec<FactAttribution>,
}

/// Article record (original or wire duplicate) in `ClusterTraceResponse`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceArticleItem {
    pub id: String,
    pub outlet_id: String,
    pub outlet_name_en: String,
    pub outlet_name_bn: String,
    pub outlet_scope: OutletScope,
    pub language: LanguageCode,
    pub title: String,
    pub url: String,
    pub published_time: String,
    pub is_wire_duplicate: bool,
    pub duplicate_of_article_id: Option<String>,
}

/// Compact summary for parent/followup cluster threading.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RelatedClusterSummary {
    pub id: String,
    pub headline_en: String,
    pub headline_bn: String,
    pub event_time: String,
    pub corroboration_index: f64,
    pub location_precision: LocationPrecision,
    pub district_name_en: Option<String>,
    pub district_name_bn: Option<String>,
}

/// Compact parent Developing Event summary embedded in `ClusterTraceResponse`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelatedDevelopingEventSummary {
    pub id: String,
    pub status: DevelopingEventStatus,
    pub sensitivity_tier: DevelopingEventTier,
    pub title_en: String,
    pub title_bn: String,
    pub cluster_count: i32,
    pub distinct_bst_days: i32,
}

/// Response model for `GET /api/v1/news/clusters/{id}/trace`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterTraceResponse {
    pub cluster: NewsPinDetail,
    pub fact_attributions_detailed: Vec<TraceFactAttribution>,
    pub revisions: Vec<ClusterRevisionItem>,
    pub all_articles: Vec<TraceArticleItem>,
    pub parent_cluster: Option<RelatedClusterSummary>,
    pub followup_clusters: Vec<RelatedClusterSummary>,
    #[serde(default)]
    pub thread_clusters: Vec<RelatedClusterSummary>,
    pub developing_event: Option<RelatedDevelopingEventSummary>,
}

/// Single facet bucket value and matching cluster count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FacetBucket {
    pub value: String,
    pub count: i64,
}

/// Disjunctive facet counts and total matched clusters for `GET /api/v1/news/facets`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewsFacetsResponse {
    pub total_count: i64,
    pub categories: Vec<FacetBucket>,
    pub divisions: Vec<FacetBucket>,
    pub precisions: Vec<FacetBucket>,
    pub content_types: Vec<FacetBucket>,
    pub languages: Vec<FacetBucket>,
    pub coverage_scopes: Vec<FacetBucket>,
}

/// Active news outlet metadata for filter pickers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilterOptionOutlet {
    pub id: String,
    pub name_en: String,
    pub name_bn: String,
    pub scope: OutletScope,
    pub language: LanguageCode,
    pub district_id: Option<String>,
}

/// Upazila or city corporation metadata for geo filter pickers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilterOptionUpazila {
    pub id: String,
    pub district_id: String,
    pub division_id: String,
    #[serde(rename = "type")]
    pub r#type: UpazilaType,
    pub name_en: String,
    pub name_bn: String,
}

/// Cached outlet and upazila options for `GET /api/v1/news/filter-options`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewsFilterOptionsResponse {
    pub outlets: Vec<FilterOptionOutlet>,
    pub upazilas: Vec<FilterOptionUpazila>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portal_enum_wire_representations() {
        assert_eq!(
            serde_json::to_value(UpazilaType::CityCorporation).unwrap(),
            "city_corporation"
        );
        assert_eq!(serde_json::to_value(UpazilaType::Upazila).unwrap(), "upazila");
        assert_eq!(
            serde_json::to_value(CoverageScopeFilter::LocalOnly).unwrap(),
            "local_only"
        );
        assert_eq!(
            serde_json::to_value(FilterLanguage::Bilingual).unwrap(),
            "bilingual"
        );
        assert_eq!(
            serde_json::to_value(ClusterSortMode::Corroboration).unwrap(),
            "corroboration"
        );
        assert_eq!(
            serde_json::to_value(ContentType::Editorial).unwrap(),
            "editorial"
        );
    }
}
