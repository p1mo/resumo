//! Header parsing and segment planning. Pure functions, no I/O.

use reqwest::header::{HeaderMap, HeaderName, ACCEPT_RANGES, CONTENT_RANGE, ETAG, LAST_MODIFIED};

/// One slice of the remote object.
///
/// `end` is inclusive. `None` means "until the server closes the body"
/// (chunked or unknown length). `cursor` is the next absolute offset to write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SegmentPlan {
    pub(crate) start: u64,
    pub(crate) end: Option<u64>,
    pub(crate) cursor: u64,
}

impl SegmentPlan {
    pub(crate) fn is_complete(&self) -> bool {
        match self.end {
            Some(end) => self.cursor == end.saturating_add(1),
            None => false,
        }
    }
}

/// Split `total` bytes into at most `concurrency` inclusive ranges.
///
/// Returns an empty plan when `total == 0`.
pub(crate) fn plan_segments(total: u64, concurrency: usize) -> Vec<SegmentPlan> {
    if total == 0 {
        return Vec::new();
    }
    let concurrency = concurrency.max(1);
    let count = (concurrency as u64).min(total) as usize;
    let size = total.div_ceil(count as u64);
    let mut segments = Vec::with_capacity(count);
    let mut start = 0_u64;
    while start < total {
        let end = start.saturating_add(size).saturating_sub(1).min(total - 1);
        segments.push(SegmentPlan {
            start,
            end: Some(end),
            cursor: start,
        });
        start = end.saturating_add(1);
    }
    segments
}

pub(crate) fn choose_concurrency(total: Option<u64>, requested: usize) -> usize {
    if requested > 0 {
        return requested.clamp(1, 32);
    }
    let Some(total) = total else {
        return 1;
    };
    const PER_CONNECTION: u64 = 8 * 1024 * 1024;
    (total / PER_CONNECTION).clamp(1, 8) as usize
}

pub(crate) fn header_str(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

/// Strong validators only. Weak `ETag`s (`W/...`) must not be used with `If-Range`.
pub(crate) fn strong_etag(headers: &HeaderMap) -> Option<String> {
    header_str(headers, ETAG).filter(|value| !value.starts_with("W/"))
}

pub(crate) fn last_modified(headers: &HeaderMap) -> Option<String> {
    header_str(headers, LAST_MODIFIED)
}

pub(crate) fn accepts_byte_ranges(headers: &HeaderMap) -> bool {
    headers
        .get(ACCEPT_RANGES)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case("bytes"))
        })
}

/// A 206 is acceptable when the validator is absent (If-Range already passed)
/// or present and unchanged. A different validator is never acceptable.
pub(crate) fn validators_match(
    headers: &HeaderMap,
    etag: Option<&str>,
    last_modified_value: Option<&str>,
) -> bool {
    if let Some(expected) = etag {
        return headers
            .get(ETAG)
            .and_then(|value| value.to_str().ok())
            .is_none_or(|value| value == expected);
    }
    if let Some(expected) = last_modified_value {
        return headers
            .get(LAST_MODIFIED)
            .and_then(|value| value.to_str().ok())
            .is_none_or(|value| value == expected);
    }
    false
}

pub(crate) fn resume_validator<'a>(
    etag: Option<&'a str>,
    last_modified_value: Option<&'a str>,
) -> Option<&'a str> {
    etag.or(last_modified_value)
}

/// `Content-Range: bytes START-END/TOTAL` where `TOTAL` may be `*`.
pub(crate) fn parse_content_range(headers: &HeaderMap) -> Option<(u64, u64, Option<u64>)> {
    let value = headers
        .get(CONTENT_RANGE)?
        .to_str()
        .ok()?
        .strip_prefix("bytes ")?;
    let (range, total) = value.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    let start = start.parse::<u64>().ok()?;
    let end = end.parse::<u64>().ok()?;
    if start > end {
        return None;
    }
    let total = if total == "*" {
        None
    } else {
        Some(total.parse::<u64>().ok()?)
    };
    if total.is_some_and(|total| end >= total) {
        return None;
    }
    Some((start, end, total))
}

/// `Content-Range: bytes */TOTAL` from a 416 response.
pub(crate) fn parse_unsatisfied_total(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(CONTENT_RANGE)?
        .to_str()
        .ok()?
        .strip_prefix("bytes */")?
        .parse::<u64>()
        .ok()
}

pub(crate) fn range_header(start: u64, end: Option<u64>) -> String {
    match end {
        Some(end) => format!("bytes={start}-{end}"),
        None => format!("bytes={start}-"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::{HeaderValue, CONTENT_RANGE};

    fn map(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_RANGE, HeaderValue::from_str(value).unwrap());
        headers
    }

    #[test]
    fn plans_cover_the_object_without_overlap() {
        let segments = plan_segments(10, 3);
        assert_eq!(
            segments,
            vec![
                SegmentPlan {
                    start: 0,
                    end: Some(3),
                    cursor: 0
                },
                SegmentPlan {
                    start: 4,
                    end: Some(7),
                    cursor: 4
                },
                SegmentPlan {
                    start: 8,
                    end: Some(9),
                    cursor: 8
                },
            ]
        );
        let covered: u64 = segments
            .iter()
            .map(|segment| {
                let end = segment.end.unwrap();
                end - segment.start + 1
            })
            .sum();
        assert_eq!(covered, 10);
    }

    #[test]
    fn empty_object_has_no_segments() {
        assert!(plan_segments(0, 4).is_empty());
    }

    #[test]
    fn single_byte_is_one_segment() {
        assert_eq!(
            plan_segments(1, 8),
            vec![SegmentPlan {
                start: 0,
                end: Some(0),
                cursor: 0
            }]
        );
    }

    #[test]
    fn parses_closed_and_unbounded_totals() {
        assert_eq!(
            parse_content_range(&map("bytes 0-9/100")),
            Some((0, 9, Some(100)))
        );
        assert_eq!(parse_content_range(&map("bytes 0-9/*")), Some((0, 9, None)));
        assert_eq!(parse_content_range(&map("bytes 5-4/10")), None);
        assert_eq!(parse_content_range(&map("bytes 0-10/10")), None);
    }

    #[test]
    fn rejects_weak_etags() {
        let mut headers = HeaderMap::new();
        headers.insert(ETAG, HeaderValue::from_static("W/\"1\""));
        assert!(strong_etag(&headers).is_none());
        headers.insert(ETAG, HeaderValue::from_static("\"1\""));
        assert_eq!(strong_etag(&headers).as_deref(), Some("\"1\""));
    }

    #[test]
    fn validator_mismatch_is_fatal_missing_is_ok() {
        let mut headers = HeaderMap::new();
        // A 206 may omit the validator; If-Range already enforced it.
        assert!(validators_match(&headers, Some("\"a\""), None));
        headers.insert(ETAG, HeaderValue::from_static("\"a\""));
        assert!(validators_match(&headers, Some("\"a\""), None));
        headers.insert(ETAG, HeaderValue::from_static("\"b\""));
        assert!(!validators_match(&headers, Some("\"a\""), None));
        assert!(!validators_match(&HeaderMap::new(), None, None));
    }
}
