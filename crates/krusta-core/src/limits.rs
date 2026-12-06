//! Flow control: limits on how fast and how much a tenant, a project, a provider key, an
//! agent or a tool may run (RFC 0012, the fields of RFC 0011's per-tenant limits).
//!
//! Before every model call and before a step's tool calls, the engine asks a
//! [`RateLimiter`] for a [`Permit`] under every key that applies. A limiter shared by
//! every replica (Redis, Postgres) keeps the counts, so a limit holds across processes.
//! When a limit is reached the run waits briefly, then pauses until the limiter says it
//! may continue; it never spins.
//!
//! These are the types only. The engine uses them, and limiter backends implement the
//! trait, in Phase 4.

use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::id::{AgentId, ProjectId, ProviderName, SecretName, TenantId, ToolName};

/// The largest number a limit may hold: 2^53 - 1, so it is exact in every JSON reader.
pub const MAX_LIMIT: u64 = (1 << 53) - 1;

/// What a limit is counted on.
///
/// Every key but [`ProviderKey`](Self::ProviderKey) is counted inside the caller's tenant.
/// A provider key is counted under the key's owner, so every tenant and replica that uses
/// one key shares its bucket, as the provider does. Only counts are shared, never data.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RateKey {
    /// The whole tenant.
    Tenant,
    /// One project of the tenant.
    Project {
        /// The project.
        project_id: ProjectId,
    },
    /// A model provider key, counted where the key is defined.
    ProviderKey {
        /// The provider.
        provider: ProviderName,
        /// The key: a reference to the stored secret, never its value.
        key: SecretRef,
    },
    /// One agent.
    Agent {
        /// The agent.
        agent_id: AgentId,
    },
    /// One tool.
    Tool {
        /// The tool.
        name: ToolName,
    },
    /// A key added by a newer version.
    #[serde(other)]
    Unknown,
}

/// A reference to a stored secret, never its value. Where it is defined decides who may
/// use it and where its rate limit is counted.
///
/// ```
/// use krusta_core::id::{SecretName, TenantId};
/// use krusta_core::limits::{SecretOwner, SecretRef};
///
/// let key = SecretRef::new(
///     SecretOwner::Tenant { tenant_id: TenantId::local() },
///     SecretName::try_from("anthropic_api_key")?,
/// );
/// assert_eq!(key.name.as_str(), "anthropic_api_key");
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct SecretRef {
    /// Who defined the secret.
    pub owner: SecretOwner,
    /// Its name within the owner.
    pub name: SecretName,
}

impl SecretRef {
    /// The secret `name` of `owner`.
    #[must_use]
    pub const fn new(owner: SecretOwner, name: SecretName) -> Self {
        Self { owner, name }
    }
}

/// Who defined a secret.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum SecretOwner {
    /// The application, for every tenant.
    App,
    /// One tenant.
    Tenant {
        /// The tenant.
        tenant_id: TenantId,
    },
    /// One project of a tenant.
    Project {
        /// The tenant.
        tenant_id: TenantId,
        /// The project.
        project_id: ProjectId,
    },
    /// An owner added by a newer version.
    #[serde(other)]
    Unknown,
}

/// The limits on one [`RateKey`]. Each one that is set must be between 1 and
/// [`MAX_LIMIT`], and at least one must be set: [`FlowLimitBuilder::build`] fails with
/// `invalid_input` otherwise, and deserialization runs the same checks.
///
/// ```
/// use krusta_core::limits::{FlowLimit, RateKey};
///
/// let limit = FlowLimit::builder(RateKey::Tenant)
///     .requests_per_minute(600)
///     .tokens_per_minute(2_000_000)
///     .build()?;
/// assert_eq!(limit.requests_per_minute, Some(600));
/// assert!(FlowLimit::builder(RateKey::Tenant).requests_per_minute(0).build().is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "FlowLimitRecord")]
#[non_exhaustive]
pub struct FlowLimit {
    /// What the limits are counted on.
    pub key: RateKey,
    /// Run segments (from a start or resume to a suspension or the end) at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_segments: Option<u32>,
    /// Model or tool calls per minute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_per_minute: Option<u32>,
    /// Model tokens (input and output) per minute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_per_minute: Option<u64>,
}

impl FlowLimit {
    /// Starts a limit on `key`.
    pub const fn builder(key: RateKey) -> FlowLimitBuilder {
        FlowLimitBuilder {
            record: FlowLimitRecord {
                key,
                max_concurrent_segments: None,
                requests_per_minute: None,
                tokens_per_minute: None,
            },
        }
    }
}

/// Builds a [`FlowLimit`]; see [`FlowLimit::builder`].
#[derive(Debug, Clone)]
#[must_use]
pub struct FlowLimitBuilder {
    record: FlowLimitRecord,
}

impl FlowLimitBuilder {
    /// Sets the run segments at once.
    pub const fn max_concurrent_segments(mut self, max: u32) -> Self {
        self.record.max_concurrent_segments = Some(max);
        self
    }

    /// Sets the calls per minute.
    pub const fn requests_per_minute(mut self, max: u32) -> Self {
        self.record.requests_per_minute = Some(max);
        self
    }

    /// Sets the tokens per minute.
    pub const fn tokens_per_minute(mut self, max: u64) -> Self {
        self.record.tokens_per_minute = Some(max);
        self
    }

    /// The limit. Fails with `invalid_input` for a zero, a number above [`MAX_LIMIT`], or
    /// no limit at all.
    pub fn build(self) -> Result<FlowLimit> {
        FlowLimit::try_from(self.record)
    }
}

/// The unchecked fields of a [`FlowLimit`], as read from JSON. Its schema is the
/// [`FlowLimit`] schema.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[schemars(rename = "FlowLimit")]
struct FlowLimitRecord {
    /// What the limits are counted on.
    key: RateKey,
    /// Run segments (from a start or resume to a suspension or the end) at once.
    #[serde(default)]
    #[schemars(range(min = 1))]
    max_concurrent_segments: Option<u32>,
    /// Model or tool calls per minute.
    #[serde(default)]
    #[schemars(range(min = 1))]
    requests_per_minute: Option<u32>,
    /// Model tokens (input and output) per minute.
    #[serde(default)]
    #[schemars(range(min = 1, max = 9_007_199_254_740_991_u64))]
    tokens_per_minute: Option<u64>,
}

impl TryFrom<FlowLimitRecord> for FlowLimit {
    type Error = Error;
    fn try_from(record: FlowLimitRecord) -> Result<Self> {
        let limits = [
            (
                "max_concurrent_segments",
                record.max_concurrent_segments.map(u64::from),
            ),
            (
                "requests_per_minute",
                record.requests_per_minute.map(u64::from),
            ),
            ("tokens_per_minute", record.tokens_per_minute),
        ];
        if limits.iter().all(|(_, value)| value.is_none()) {
            return Err(Error::invalid_input(
                "a flow limit must set at least one limit",
            ));
        }
        if let Some((name, _)) = limits
            .iter()
            .find(|(_, value)| value.is_some_and(|v| v == 0 || v > MAX_LIMIT))
        {
            return Err(Error::invalid_input(format!(
                "flow limit `{name}` must be between 1 and {MAX_LIMIT}"
            )));
        }
        Ok(Self {
            key: record.key,
            max_concurrent_segments: record.max_concurrent_segments,
            requests_per_minute: record.requests_per_minute,
            tokens_per_minute: record.tokens_per_minute,
        })
    }
}

/// What one call costs against the limits: requests and tokens.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Cost {
    /// Requests (model or tool calls).
    pub requests: u32,
    /// Tokens (an estimate when reserving, the real usage when settling).
    pub tokens: u64,
}

impl Cost {
    /// A cost of `requests` requests and `tokens` tokens.
    #[must_use]
    pub const fn new(requests: u32, tokens: u64) -> Self {
        Self { requests, tokens }
    }
}

/// The answer of [`RateLimiter::acquire`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Acquire {
    /// Reserved under every key.
    Granted(Permit),
    /// A limit is reached; nothing was reserved. Try again after this long.
    Wait {
        /// How long to wait.
        retry_after: Duration,
    },
}

/// A reservation made by [`RateLimiter::acquire`]. Opaque: only the limiter that issued it
/// reads its token.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Permit {
    token: String,
}

impl Permit {
    /// A permit with a limiter-defined token. For limiter implementations.
    #[must_use]
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
        }
    }

    /// The limiter-defined token. For limiter implementations.
    pub fn token(&self) -> &str {
        &self.token
    }
}

/// Shared counters behind the limits, so every replica sees the same numbers.
///
/// # Contract
///
/// - `acquire` reserves `cost` under every key or under none of them, and answers
///   [`Acquire::Wait`] when any key is at its limit.
/// - A permit expires after `ttl` unless renewed, so a worker that dies returns what it
///   held. `renew` of an expired or unknown permit fails with `conflict`.
/// - `settle` corrects the reservation with the real usage and releases its concurrency
///   slot. It consumes the permit; settling an expired, unknown or already settled permit
///   fails with `conflict`.
/// - Keys other than [`RateKey::ProviderKey`] are counted inside `tenant`.
/// - A limiter that cannot keep one of these rules answers `unsupported` (rule 22).
#[async_trait]
pub trait RateLimiter: Send + Sync {
    /// Reserves `cost` under every key, or under none of them.
    async fn acquire(
        &self,
        tenant: &TenantId,
        keys: &[RateKey],
        cost: Cost,
        ttl: Duration,
    ) -> Result<Acquire>;
    /// Extends a permit; renewed together with the run's lease.
    async fn renew(&self, permit: &Permit, ttl: Duration) -> Result<()>;
    /// Corrects a reservation with the real usage and releases its concurrency slot.
    async fn settle(&self, permit: Permit, actual: Cost) -> Result<()>;
    /// Applies the provider's own view (its rate-limit headers or a `429`) to a key.
    async fn observe(
        &self,
        tenant: &TenantId,
        key: &RateKey,
        remaining: Cost,
        reset_in: Duration,
    ) -> Result<()>;
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync + ?Sized>() {}
    assert_send_sync::<dyn RateLimiter>();
    assert_send_sync::<FlowLimit>();
    assert_send_sync::<Permit>();
    assert_send_sync::<Acquire>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn flow_limits_are_checked_when_built_and_when_read() {
        let limit = FlowLimit::builder(RateKey::Agent {
            agent_id: AgentId::try_from("support").unwrap(),
        })
        .max_concurrent_segments(10)
        .build()
        .unwrap();
        let json = serde_json::to_value(&limit).unwrap();
        assert_eq!(
            json,
            json!({"key": {"type": "agent", "agent_id": "support"}, "max_concurrent_segments": 10})
        );
        assert_eq!(serde_json::from_value::<FlowLimit>(json).unwrap(), limit);

        for bad in [
            json!({"key": {"type": "tenant"}}),
            json!({"key": {"type": "tenant"}, "requests_per_minute": 0}),
            json!({"key": {"type": "tenant"}, "tokens_per_minute": MAX_LIMIT + 1}),
        ] {
            assert!(serde_json::from_value::<FlowLimit>(bad).is_err());
        }
        assert!(FlowLimit::builder(RateKey::Tenant).build().is_err());
        assert!(
            FlowLimit::builder(RateKey::Tenant)
                .tokens_per_minute(MAX_LIMIT)
                .build()
                .is_ok()
        );
    }

    #[test]
    fn provider_keys_name_the_secret_not_its_value() {
        let key = RateKey::ProviderKey {
            provider: ProviderName::try_from("anthropic").unwrap(),
            key: SecretRef::new(SecretOwner::App, SecretName::try_from("main_key").unwrap()),
        };
        let json = serde_json::to_value(&key).unwrap();
        assert_eq!(
            json,
            json!({
                "type": "provider_key",
                "provider": "anthropic",
                "key": {"owner": {"type": "app"}, "name": "main_key"}
            })
        );
        assert_eq!(serde_json::from_value::<RateKey>(json).unwrap(), key);
        let newer: RateKey = serde_json::from_value(json!({"type": "region"})).unwrap();
        assert_eq!(newer, RateKey::Unknown);
    }
}
