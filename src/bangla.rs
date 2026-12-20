//! Bangla Unicode normalization and script detection.
//!
//! 1:1 port of `normalize_bangla()` from `backend/app/pipeline/normalize.py`
//! and `_detect_lang()` from `backend/app/api/search.py`.

use std::borrow::Cow;
use unicode_normalization::UnicodeNormalization;

/// Decomposed Bangla nukta sequences mapped to their precomposed forms.
///
/// Order matches `_NUKTA_MAP` in `backend/app/pipeline/normalize.py`.
const NUKTA_MAP: &[(&str, &str)] = &[
    ("\u{09af}\u{09bc}", "\u{09df}"), // য + ় -> য়
    ("\u{09a1}\u{09bc}", "\u{09dc}"), // ড + ় -> ড়
    ("\u{09a2}\u{09bc}", "\u{09dd}"), // ঢ + ় -> ঢ়
    ("\u{09ac}\u{09bc}", "\u{09b0}"), // ব + ় -> র
];

/// Bangla ra-yaphala ZWJ conjunct in standard order (র + ZWJ + ্ + য).
const RA_YAPHALA_STD: &str = "\u{09b0}\u{200d}\u{09cd}\u{09af}";

/// Bangla ra-yaphala ZWJ conjunct in alternate order (র + ্ + ZWJ + য).
const RA_YAPHALA_ALT: &str = "\u{09b0}\u{09cd}\u{200d}\u{09af}";

/// Unconditionally stripped zero-width characters (ZWSP, ZWNJ, BOM).
#[inline]
fn is_unconditional_zw(ch: char) -> bool {
    matches!(ch, '\u{200b}' | '\u{200c}' | '\u{feff}')
}

/// Normalize Bangla text while preserving precomposed nuktas, ra-yaphala ZWJ
/// conjuncts, and both Bangla and ASCII digits.
///
/// Steps (strictly matching `backend/app/pipeline/normalize.py::normalize_bangla`):
/// 1. Apply Unicode NFC first.
/// 2. Replace decomposed Bangla nukta sequences with precomposed codepoints
///    (never apply NFC afterwards, as NFC decomposes য়, ড়, and ঢ়).
/// 3. Strip `\u{200b}`, `\u{200c}`, and `\u{feff}` unconditionally.
/// 4. Strip stray `\u{200d}` (ZWJ) except in Bangla ra-yaphala sequences
///    `\u{09b0}\u{200d}\u{09cd}\u{09af}` and `\u{09b0}\u{09cd}\u{200d}\u{09af}`.
/// 5. Collapse runs of Unicode whitespace to a single ASCII space and trim.
pub fn normalize_bangla(text: &str) -> String {
    // 1. NFC first.
    let mut s: String = text.nfc().collect();

    // 2. Replace decomposed Bangla nukta sequences in exact order.
    for &(decomposed, precomposed) in NUKTA_MAP {
        if s.contains(decomposed) {
            s = s.replace(decomposed, precomposed);
        }
    }

    // 3. Strip ZWSP, ZWNJ, and BOM unconditionally before scanning for ZWJ
    //    so embedded zero-width chars cannot break ra-yaphala matching.
    let zw_stripped: Cow<'_, str> = if s.chars().any(is_unconditional_zw) {
        Cow::Owned(s.chars().filter(|&ch| !is_unconditional_zw(ch)).collect())
    } else {
        Cow::Borrowed(&s)
    };

    // 4 & 5. Strip stray ZWJ (preserving both ra-yaphala orders) and collapse
    //        Unicode whitespace runs to a single ASCII space, trimming edges.
    let bytes = zw_stripped.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    let mut pending_ws = false;

    while i < bytes.len() {
        let rest = &zw_stripped[i..];

        if rest.starts_with(RA_YAPHALA_STD) {
            if pending_ws && !out.is_empty() {
                out.push(' ');
            }
            pending_ws = false;
            out.push_str(RA_YAPHALA_STD);
            i += RA_YAPHALA_STD.len();
            continue;
        }

        if rest.starts_with(RA_YAPHALA_ALT) {
            if pending_ws && !out.is_empty() {
                out.push(' ');
            }
            pending_ws = false;
            out.push_str(RA_YAPHALA_ALT);
            i += RA_YAPHALA_ALT.len();
            continue;
        }

        let ch = rest.chars().next().expect("i < bytes.len() on UTF-8 boundary");
        i += ch.len_utf8();

        if ch == '\u{200d}' {
            continue;
        }

        if ch.is_whitespace() || matches!(ch, '\u{1c}'..='\u{1f}') {
            pending_ws = true;
        } else {
            if pending_ws && !out.is_empty() {
                out.push(' ');
            }
            pending_ws = false;
            out.push(ch);
        }
    }

    out
}

/// Detect whether normalized query text is Bangla or English.
///
/// Returns `"bn"` if any character falls in the Bengali Unicode block
/// (`U+0980..=U+09FF`), otherwise `"en"`.
pub fn detect_lang(text_norm: &str) -> &'static str {
    if text_norm
        .chars()
        .any(|ch| ('\u{0980}'..='\u{09ff}').contains(&ch))
    {
        "bn"
    } else {
        "en"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nuktas_decomposed_to_precomposed_without_post_nfc() {
        let ya_decomposed = "\u{09af}\u{09bc}";
        let ya_norm = normalize_bangla(ya_decomposed);
        assert_eq!(ya_norm, "\u{09df}");
        assert_ne!(ya_norm, ya_norm.nfc().collect::<String>());

        let dda_decomposed = "\u{09a1}\u{09bc}";
        let dda_norm = normalize_bangla(dda_decomposed);
        assert_eq!(dda_norm, "\u{09dc}");
        assert_ne!(dda_norm, dda_norm.nfc().collect::<String>());

        let ddha_decomposed = "\u{09a2}\u{09bc}";
        let ddha_norm = normalize_bangla(ddha_decomposed);
        assert_eq!(ddha_norm, "\u{09dd}");
        assert_ne!(ddha_norm, ddha_norm.nfc().collect::<String>());

        let ba_nukta = "\u{09ac}\u{09bc}";
        assert_eq!(normalize_bangla(ba_nukta), "\u{09b0}");

        // Already precomposed inputs must remain precomposed after NFC + remap.
        assert_eq!(normalize_bangla("\u{09df}\u{09dc}\u{09dd}"), "\u{09df}\u{09dc}\u{09dd}");
    }

    #[test]
    fn ra_yaphala_zwj_both_orders_preserved() {
        let std_seq = "র\u{200d}্য";
        assert_eq!(std_seq, RA_YAPHALA_STD);
        assert_eq!(normalize_bangla(std_seq), std_seq);
        assert_eq!(normalize_bangla(&format!("  {std_seq}াব  ")), format!("{std_seq}াব"));

        let alt_seq = "র্\u{200d}য";
        assert_eq!(alt_seq, RA_YAPHALA_ALT);
        assert_eq!(normalize_bangla(alt_seq), alt_seq);
        assert_eq!(normalize_bangla(&format!("  {alt_seq}াব  ")), format!("{alt_seq}াব"));

        // Embedded ZWSP/ZWNJ/BOM stripped first should still preserve ra-yaphala ZWJ.
        let with_zwsp = "\u{09b0}\u{200d}\u{200b}\u{09cd}\u{09af}";
        assert_eq!(normalize_bangla(with_zwsp), RA_YAPHALA_STD);
    }

    #[test]
    fn stray_zwj_stripped() {
        assert_eq!(normalize_bangla("বাং\u{200d}লা"), "বাংলা");
        assert_eq!(normalize_bangla("a\u{200d}b"), "ab");
        assert_eq!(normalize_bangla("\u{200d}ক\u{200d}"), "ক");
        // Double ZWJ inside ra-yaphala does not match either conjunct order.
        assert_eq!(
            normalize_bangla("\u{09b0}\u{200d}\u{200d}\u{09cd}\u{09af}"),
            "\u{09b0}\u{09cd}\u{09af}"
        );
    }

    #[test]
    fn zero_width_and_bom_stripped() {
        assert_eq!(
            normalize_bangla("\u{feff}ঢা\u{200b}কা\u{200c} শহর\u{200b}"),
            "ঢাকা শহর"
        );
        assert_eq!(normalize_bangla("\u{200b}\u{200c}\u{feff}\u{200d}"), "");
    }

    #[test]
    fn digits_preserved() {
        assert_eq!(normalize_bangla("২০২৬ এবং 2026 — ০১২৩৪৫৬৭৮৯ 0123456789"), "২০২৬ এবং 2026 — ০১২৩৪৫৬৭৮৯ 0123456789");
    }

    #[test]
    fn whitespace_collapsed_and_trimmed() {
        let input = "  \t\nঢাকা\u{00a0}\u{2003}\r\n  বন্যার   খবর \t ";
        assert_eq!(normalize_bangla(input), "ঢাকা বন্যার খবর");
        assert_eq!(normalize_bangla("   \t\n  "), "");
        assert_eq!(normalize_bangla("a\u{001c}b"), "a b");
        assert_eq!(normalize_bangla("a \u{200d} b"), "a b");
    }

    #[test]
    fn nfc_applied_before_nukta_replacement() {
        // Latin 'e' + combining acute accent -> NFC precomposed 'é'.
        assert_eq!(normalize_bangla("cafe\u{0301}"), "café");
        // Combined with decomposed Bangla nukta.
        assert_eq!(normalize_bangla("cafe\u{0301} \u{09af}\u{09bc}"), "café \u{09df}");
    }

    #[test]
    fn detect_lang_cases() {
        assert_eq!(detect_lang("dhaka flood"), "en");
        assert_eq!(detect_lang("ঢাকা বন্যা"), "bn");
        assert_eq!(detect_lang("flood in ঢাকা 2026"), "bn");
        assert_eq!(detect_lang(""), "en");
        assert_eq!(detect_lang("123456"), "en");
        assert_eq!(detect_lang("২০২৬"), "bn");
        assert_eq!(detect_lang("\u{0980}"), "bn");
        assert_eq!(detect_lang("\u{09ff}"), "bn");
        assert_eq!(detect_lang("\u{097f}"), "en");
        assert_eq!(detect_lang("\u{0a00}"), "en");
    }
}
