//! AWS Signature Version 4 for the S3-compatible API of R2, and the date formats it needs.
//!
//! Hand-written on purpose: the whole algorithm is a canonical string and four HMACs, and
//! the official `aws-sigv4` crate would pull in the AWS Smithy runtime.

use hmac::{Hmac, KeyInit, Mac};
use krusta_core::{Error, ErrorCode, Result};
use sha2::{Digest, Sha256};

/// SHA-256 of an empty body, used by every request without a payload.
pub(crate) const EMPTY_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Access key pair and region of an S3-compatible endpoint.
#[derive(Clone)]
pub(crate) struct SigningKey {
    pub(crate) access_key_id: String,
    pub(crate) secret_access_key: String,
    pub(crate) region: String,
}

/// What gets signed.
pub(crate) struct SignRequest<'a> {
    /// HTTP method, upper case.
    pub(crate) method: &'a str,
    /// `host` or `host:port`, exactly as sent in the `Host` header.
    pub(crate) host: &'a str,
    /// Already URI-encoded path (see [`encode_path`]).
    pub(crate) path: &'a str,
    /// Decoded query parameters.
    pub(crate) query: &'a [(&'a str, String)],
    /// Hex SHA-256 of the body.
    pub(crate) payload_sha256: &'a str,
    /// Seconds since the Unix epoch.
    pub(crate) unix_seconds: i64,
}

/// Headers to add to the request.
pub(crate) struct SignedHeaders {
    pub(crate) authorization: String,
    pub(crate) amz_date: String,
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, b| {
            // Writing to a String never fails.
            let _ = write!(out, "{b:02x}");
            out
        })
}

fn hmac(key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!("cannot set up HMAC-SHA256: {err}"),
        )
        .with_source(err)
    })?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().to_vec())
}

/// URI-encodes one value the way `SigV4` wants: everything but `A-Z a-z 0-9 - _ . ~`.
/// With `keep_slash`, `/` stays as is (object key paths).
pub(crate) fn uri_encode(value: &str, keep_slash: bool) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        let unreserved = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~');
        if unreserved || (keep_slash && byte == b'/') {
            out.push(char::from(byte));
        } else {
            // Writing to a String never fails.
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

/// The canonical (and sent) path for an object key in a bucket, path-style.
pub(crate) fn encode_path(bucket: &str, key: &str) -> String {
    format!("/{}/{}", uri_encode(bucket, false), uri_encode(key, true))
}

/// The canonical query string: encoded pairs sorted by name, then value.
pub(crate) fn canonical_query(query: &[(&str, String)]) -> String {
    let mut pairs: Vec<(String, String)> = query
        .iter()
        .map(|(k, v)| (uri_encode(k, false), uri_encode(v, false)))
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Signs a request. The caller must send `host`, `x-amz-date` and `x-amz-content-sha256`
/// headers with the values used here.
///
/// Fails with `backend` only if HMAC-SHA256 rejects a key, which it never does (HMAC takes
/// keys of any length).
pub(crate) fn sign(key: &SigningKey, request: &SignRequest<'_>) -> Result<SignedHeaders> {
    let amz_date = amz_date(request.unix_seconds);
    let date = &amz_date[..8];
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_request = format!(
        "{}\n{}\n{}\nhost:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n\n{}\n{}",
        request.method,
        request.path,
        canonical_query(request.query),
        request.host,
        request.payload_sha256,
        amz_date,
        signed_headers,
        request.payload_sha256,
    );
    let scope = format!("{date}/{}/s3/aws4_request", key.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let k_date = hmac(
        format!("AWS4{}", key.secret_access_key).as_bytes(),
        date.as_bytes(),
    )?;
    let k_region = hmac(&k_date, key.region.as_bytes())?;
    let k_service = hmac(&k_region, b"s3")?;
    let k_signing = hmac(&k_service, b"aws4_request")?;
    let signature = hex(&hmac(&k_signing, string_to_sign.as_bytes())?);
    Ok(SignedHeaders {
        authorization: format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            key.access_key_id
        ),
        amz_date,
    })
}

/// Days since 1970-01-01 to a civil date (proleptic Gregorian), after Howard Hinnant.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    // `day` is in 1..=31 and `month` in 1..=12 by construction.
    (
        year,
        u32::try_from(month).unwrap_or(1),
        u32::try_from(day).unwrap_or(1),
    )
}

/// A civil date to days since 1970-01-01.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year.rem_euclid(400);
    let month = i64::from(month);
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `YYYYMMDDTHHMMSSZ`.
fn amz_date(unix_seconds: i64) -> String {
    let (year, month, day) = civil_from_days(unix_seconds.div_euclid(86_400));
    let secs = unix_seconds.rem_euclid(86_400);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        secs / 3600,
        secs % 3600 / 60,
        secs % 60
    )
}

/// `(year, month, day)` and `(hour, minute, second)` in UTC, plus milliseconds.
fn to_millis(
    (year, month, day): (i64, u32, u32),
    (h, m, s): (i64, i64, i64),
    millis: i64,
) -> Option<i64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || h > 23 || m > 59 || s > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    Some(((days * 86_400 + h * 3600 + m * 60 + s) * 1000) + millis)
}

/// Parses ISO 8601 UTC as used in S3 XML: `2009-10-12T17:50:30.000Z`.
pub(crate) fn parse_iso8601_millis(text: &str) -> Option<i64> {
    let text = text.strip_suffix('Z')?;
    let (date, time) = text.split_once('T')?;
    let mut date = date.splitn(3, '-');
    let year = date.next()?.parse().ok()?;
    let month = date.next()?.parse().ok()?;
    let day = date.next()?.parse().ok()?;
    let (time, fraction) = time.split_once('.').unwrap_or((time, "0"));
    let mut time = time.splitn(3, ':');
    let h = time.next()?.parse().ok()?;
    let m = time.next()?.parse().ok()?;
    let s = time.next()?.parse().ok()?;
    // Milliseconds from the first three fraction digits.
    let digits: String = fraction.chars().chain("000".chars()).take(3).collect();
    let millis = digits.parse().ok()?;
    to_millis((year, month, day), (h, m, s), millis)
}

/// Parses an HTTP date (RFC 7231 IMF-fixdate): `Wed, 12 Oct 2009 17:50:00 GMT`.
pub(crate) fn parse_http_date_millis(text: &str) -> Option<i64> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let (_, rest) = text.split_once(", ")?;
    let mut parts = rest.split(' ');
    let day = parts.next()?.parse().ok()?;
    let month_name = parts.next()?;
    let month = MONTHS.iter().position(|m| *m == month_name)?;
    let year = parts.next()?.parse().ok()?;
    let mut time = parts.next()?.splitn(3, ':');
    let h = time.next()?.parse().ok()?;
    let m = time.next()?.parse().ok()?;
    let s = time.next()?.parse().ok()?;
    if parts.next()? != "GMT" {
        return None;
    }
    to_millis((year, u32::try_from(month + 1).ok()?, day), (h, m, s), 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The documented AWS example signs exactly the three headers this module signs.
    #[test]
    fn matches_the_aws_list_objects_example() {
        // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
        // "GET Bucket (List Objects)": GET /?max-keys=2&prefix=J on examplebucket.
        let key = SigningKey {
            access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
            region: "us-east-1".into(),
        };
        let query = [("max-keys", "2".to_owned()), ("prefix", "J".to_owned())];
        let signed = sign(
            &key,
            &SignRequest {
                method: "GET",
                host: "examplebucket.s3.amazonaws.com",
                path: "/",
                query: &query,
                payload_sha256: EMPTY_SHA256,
                unix_seconds: 1_369_353_600, // 2013-05-24T00:00:00Z
            },
        )
        .unwrap();
        assert_eq!(signed.amz_date, "20130524T000000Z");
        assert!(
            signed.authorization.ends_with(
                "Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
            ),
            "{}",
            signed.authorization
        );
    }

    #[test]
    fn encodes_keys() {
        assert_eq!(encode_path("b", "a/b c/ü~.txt"), "/b/a/b%20c/%C3%BC~.txt");
        assert_eq!(
            canonical_query(&[("prefix", "a/b".into()), ("list-type", "2".into())]),
            "list-type=2&prefix=a%2Fb"
        );
        assert_eq!(sha256_hex(b""), EMPTY_SHA256);
    }

    #[test]
    fn parses_dates() {
        assert_eq!(
            parse_iso8601_millis("2013-05-24T00:00:01.250Z"),
            Some(1_369_353_601_250)
        );
        assert_eq!(
            parse_iso8601_millis("2013-05-24T00:00:01Z"),
            Some(1_369_353_601_000)
        );
        assert_eq!(
            parse_http_date_millis("Fri, 24 May 2013 00:00:01 GMT"),
            Some(1_369_353_601_000)
        );
        assert_eq!(parse_http_date_millis("garbage"), None);
        assert_eq!(amz_date(0), "19700101T000000Z");
        assert_eq!(amz_date(951_782_400), "20000229T000000Z");
    }
}
