//! Configuration of [`DaytonaProvider`](crate::DaytonaProvider).

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use krusta_core::{Error, Result};

/// Default Daytona API endpoint (Daytona Cloud).
pub const DEFAULT_API_URL: &str = "https://app.daytona.io/api";

/// How [`SandboxSpec::image`](krusta_core::connector::SandboxSpec::image) is interpreted.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ImageSource {
    /// `image` names a Daytona snapshot (fast start, see the Daytona dashboard).
    #[default]
    Snapshot,
    /// `image` is a container image reference (`python:3.12-slim`). Daytona builds a
    /// snapshot from `FROM <image>` on first use, which can take minutes.
    ContainerImage,
}

/// Settings for [`DaytonaProvider`](crate::DaytonaProvider).
///
/// Build it with [`DaytonaConfig::new`] or [`DaytonaConfig::from_env`] and adjust the
/// public fields.
#[derive(Clone)]
#[non_exhaustive]
pub struct DaytonaConfig {
    /// API key (`DAYTONA_API_KEY`). Sent as a bearer token.
    pub api_key: String,
    /// API base URL (`DAYTONA_API_URL`), without trailing slash.
    pub api_url: String,
    /// Target region (`DAYTONA_TARGET`). `None` uses the organization default.
    pub target: Option<String>,
    /// How `SandboxSpec::image` is interpreted.
    pub image_source: ImageSource,
    /// Labels set on every sandbox. Defaults to `krusta=true`, so leaked sandboxes can
    /// be found and cleaned up.
    pub labels: BTreeMap<String, String>,
    /// Minutes of inactivity after which Daytona stops the sandbox. `Some(0)` disables
    /// auto-stop; `None` keeps Daytona's default. Defaults to 15.
    pub auto_stop_minutes: Option<u32>,
    /// Minutes after stopping when Daytona deletes the sandbox. `Some(0)` deletes it as
    /// soon as it stops; `None` keeps Daytona's default (never). Defaults to `Some(0)`,
    /// so a sandbox that was never destroyed stops burning credits.
    pub auto_delete_minutes: Option<u32>,
    /// How long `create` waits for the sandbox to reach the `started` state.
    pub start_timeout: Duration,
    /// Timeout of each HTTP request (not of commands: see `ExecRequest::timeout`).
    pub request_timeout: Duration,
    /// Largest HTTP response body read from Daytona, in bytes; defaults to 16 MiB. A larger
    /// body fails the call with `backend` instead of being buffered, so a command that
    /// prints without limit, or a huge file read with `read_file`, cannot exhaust host
    /// memory. It bounds the command logs of `exec` (stdout and stderr together) and the
    /// content returned by `read_file`. Must be positive.
    pub max_response_bytes: usize,
}

impl DaytonaConfig {
    /// Settings with `api_key` and the defaults for everything else.
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            api_url: DEFAULT_API_URL.to_owned(),
            target: None,
            image_source: ImageSource::default(),
            labels: BTreeMap::from([("krusta".to_owned(), "true".to_owned())]),
            auto_stop_minutes: Some(15),
            auto_delete_minutes: Some(0),
            start_timeout: Duration::from_secs(180),
            request_timeout: Duration::from_secs(60),
            max_response_bytes: 16 * 1024 * 1024,
        }
    }

    /// Reads `DAYTONA_API_KEY` (required), `DAYTONA_API_URL` and `DAYTONA_TARGET`.
    ///
    /// Fails with `invalid_input` when `DAYTONA_API_KEY` is missing or empty.
    pub fn from_env() -> Result<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        let api_key = var("DAYTONA_API_KEY")
            .ok_or_else(|| Error::invalid_input("DAYTONA_API_KEY is not set"))?;
        let mut config = Self::new(api_key);
        if let Some(url) = var("DAYTONA_API_URL") {
            config.api_url = url;
        }
        config.target = var("DAYTONA_TARGET");
        Ok(config)
    }
}

impl fmt::Debug for DaytonaConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DaytonaConfig")
            .field("api_key", &"<redacted>")
            .field("api_url", &self.api_url)
            .field("target", &self.target)
            .field("image_source", &self.image_source)
            .field("labels", &self.labels)
            .field("auto_stop_minutes", &self.auto_stop_minutes)
            .field("auto_delete_minutes", &self.auto_delete_minutes)
            .field("start_timeout", &self.start_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_the_key() {
        let shown = format!("{:?}", DaytonaConfig::new("secret-key"));
        assert!(!shown.contains("secret-key"));
        assert!(shown.contains("redacted"));
    }

    #[test]
    fn defaults_limit_leaks() {
        let config = DaytonaConfig::new("k");
        assert_eq!(config.api_url, DEFAULT_API_URL);
        assert_eq!(
            config.labels.get("krusta").map(String::as_str),
            Some("true")
        );
        assert_eq!(config.auto_delete_minutes, Some(0));
        assert_eq!(config.auto_stop_minutes, Some(15));
    }
}
