pub mod admin_events;
pub mod alerts;
pub mod clusters;
pub mod events;
pub mod filters_meta;
pub mod health;
pub mod pins;
pub mod search;
pub mod stream;

use crate::error::ApiError;

/// Parse a boolean query parameter matching Python FastAPI/Pydantic behavior.
///
/// Rejects empty/whitespace-only values and unrecognized strings with `400 INVALID_PARAMETER`.
pub fn parse_bool_query_param(
    raw: Option<&str>,
    default: bool,
    name: &str,
) -> Result<bool, ApiError> {
    let Some(val) = raw else {
        return Ok(default);
    };
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return Err(ApiError::invalid_parameter(format!(
            "Invalid boolean value '{val}' for parameter '{name}'."
        )));
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "y" | "on" | "t" => Ok(true),
        "false" | "0" | "no" | "n" | "off" | "f" => Ok(false),
        _ => Err(ApiError::invalid_parameter(format!(
            "Invalid boolean value '{val}' for parameter '{name}'."
        ))),
    }
}
