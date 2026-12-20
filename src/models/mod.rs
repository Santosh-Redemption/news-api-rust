pub mod alerts_api;
pub mod map_contract;
pub mod portal_api;

pub use alerts_api::*;
pub use map_contract::*;
pub use portal_api::*;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Tri-state field representation for PATCH endpoints:
/// omitted JSON key (`Missing`) vs explicit `null` (`Null`) vs present value (`Value(T)`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum DoubleOption<T> {
    #[default]
    Missing,
    Null,
    Value(T),
}

impl<T> DoubleOption<T> {
    pub fn is_missing(&self) -> bool {
        matches!(self, Self::Missing)
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn is_value(&self) -> bool {
        matches!(self, Self::Value(_))
    }

    pub fn as_ref(&self) -> DoubleOption<&T> {
        match self {
            Self::Missing => DoubleOption::Missing,
            Self::Null => DoubleOption::Null,
            Self::Value(v) => DoubleOption::Value(v),
        }
    }

    pub fn into_option(self) -> Option<T> {
        match self {
            Self::Missing | Self::Null => None,
            Self::Value(v) => Some(v),
        }
    }
}

impl<'de, T> Deserialize<'de> for DoubleOption<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match Option::<T>::deserialize(deserializer)? {
            Some(v) => Ok(Self::Value(v)),
            None => Ok(Self::Null),
        }
    }
}

impl<T> Serialize for DoubleOption<T>
where
    T: Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Missing | Self::Null => serializer.serialize_none(),
            Self::Value(v) => v.serialize(serializer),
        }
    }
}

/// Custom deserializer helper for use with `#[serde(default, deserialize_with = "...")]`.
pub fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<DoubleOption<T>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    DoubleOption::deserialize(deserializer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Deserialize)]
    struct PatchPayload {
        #[serde(default)]
        title: DoubleOption<String>,
        #[serde(default, deserialize_with = "deserialize_double_option")]
        summary: DoubleOption<String>,
    }

    #[test]
    fn double_option_distinguishes_missing_null_and_value() {
        let omitted: PatchPayload = serde_json::from_str("{}").unwrap();
        assert_eq!(omitted.title, DoubleOption::Missing);
        assert_eq!(omitted.summary, DoubleOption::Missing);

        let explicit_null: PatchPayload =
            serde_json::from_str(r#"{"title": null, "summary": null}"#).unwrap();
        assert_eq!(explicit_null.title, DoubleOption::Null);
        assert_eq!(explicit_null.summary, DoubleOption::Null);

        let valued: PatchPayload =
            serde_json::from_str(r#"{"title": "foo", "summary": "bar"}"#).unwrap();
        assert_eq!(valued.title, DoubleOption::Value("foo".to_string()));
        assert_eq!(valued.summary, DoubleOption::Value("bar".to_string()));

        let invalid: Result<PatchPayload, _> = serde_json::from_str(r#"{"title": 123}"#);
        assert!(invalid.is_err());
    }
}
