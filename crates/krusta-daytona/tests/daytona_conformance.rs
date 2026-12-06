//! Runs the sandbox conformance suite against real Daytona.
//!
//! Skipped unless `DAYTONA_API_KEY` is set. Creates (and destroys) several sandboxes, which
//! costs a little credit.

use krusta_daytona::DaytonaProvider;

#[tokio::test]
#[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
async fn daytona_conforms() {
    if std::env::var("DAYTONA_API_KEY").map_or(true, |k| k.trim().is_empty()) {
        eprintln!("skipping Daytona conformance: DAYTONA_API_KEY is not set");
        return;
    }
    let provider = DaytonaProvider::from_env().expect("provider from env");
    krusta_testkit::sandbox::run_all(&provider).await;
}
