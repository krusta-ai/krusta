//! Krusta errors as Laravel errors.

/// Converts a Krusta error into a Laravel error with the HTTP status of its code
/// (`ErrorCode::http_status`: `invalid_input` is 400, `not_found` 404, `conflict` 409,
/// `unsupported` 501, ...).
///
/// `?` on a Krusta error in a Laravel handler already compiles, through Laravel's blanket
/// conversion, but always answers `500`. Use this when the client should see the real
/// status. Client errors (4xx) keep their message in the response; server errors keep the
/// Krusta error as their source, which Laravel reports.
///
/// ```
/// let error = krusta_laravel::to_laravel_error(krusta_core::Error::not_found("agent", "support"));
/// assert_eq!(error.status().as_u16(), 404);
/// ```
#[track_caller]
pub fn to_laravel_error(error: krusta_core::Error) -> laravel::Error {
    let status = error.code().http_status();
    if (400..500).contains(&status) {
        laravel::abort_with(status, error.message())
    } else {
        laravel::Error::new(status, error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::Error;

    #[test]
    fn statuses_follow_the_error_code() {
        let cases = [
            (Error::invalid_input("bad"), 400),
            (Error::unauthorized("who?"), 401),
            (Error::not_found("agent", "support"), 404),
            (Error::conflict("busy"), 409),
            (Error::rate_limited("slow down"), 429),
            (Error::cancelled("stopped"), 499),
            (Error::unsupported("traces"), 501),
            (Error::model("bad gateway"), 502),
            (Error::timeout("too slow"), 504),
            (Error::backend("down"), 502),
            (Error::tool("failed"), 502),
            (Error::internal("boom"), 500),
        ];
        for (error, status) in cases {
            let code = error.code();
            assert_eq!(code.http_status(), status, "{code:?}");
            assert_eq!(
                to_laravel_error(error).status().as_u16(),
                status,
                "{code:?}"
            );
        }
    }
}
