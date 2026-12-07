//! Traces for the `/v1/traces` routes (RFC 0013): store calls under a timeout, and the
//! retention task that prunes old traces.

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use krusta_core::connector::TraceStore;
use krusta_core::observe::RetentionPolicy;
use krusta_core::trace::UnixNanos;
use krusta_core::{Error, ErrorCode, Result};

/// Default time a route waits for one trace store call.
pub(crate) const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the retention task prunes.
const RETENTION_INTERVAL: Duration = Duration::from_secs(600);

/// Traces deleted per `prune` call.
const PRUNE_LIMIT: u32 = 1000;

/// Runs one trace store call, answering `timeout` after `limit`.
pub(crate) async fn timed<T>(limit: Duration, call: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(limit, call).await.map_err(|err| {
        Error::new(
            ErrorCode::Timeout,
            format!("the trace store did not answer within {limit:?}"),
        )
        .with_source(err)
    })?
}

/// The time before which traces are deleted: now minus `policy.max_age()`, or the epoch
/// when the clock is earlier than that.
fn cutoff(policy: &RetentionPolicy, now: SystemTime) -> UnixNanos {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let before = since_epoch.saturating_sub(policy.max_age());
    UnixNanos(u64::try_from(before.as_nanos()).unwrap_or(u64::MAX))
}

/// One retention round: prunes `PRUNE_LIMIT` traces at a time until a call deletes fewer.
/// Returns how many it deleted.
pub(crate) async fn prune_round(store: &dyn TraceStore, policy: &RetentionPolicy) -> Result<u64> {
    let before = cutoff(policy, SystemTime::now());
    let mut total = 0;
    loop {
        let deleted = store.prune(before, PRUNE_LIMIT).await?;
        total += deleted;
        if deleted < u64::from(PRUNE_LIMIT) {
            return Ok(total);
        }
    }
}

/// Prunes every [`RETENTION_INTERVAL`], starting at once, until the task is aborted. A
/// failed round is logged and retried next round.
pub(crate) async fn run_retention(store: std::sync::Arc<dyn TraceStore>, policy: RetentionPolicy) {
    let mut ticker = tokio::time::interval(RETENTION_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        if let Err(err) = prune_round(store.as_ref(), &policy).await {
            log_failed_round(&err);
        }
    }
}

fn log_failed_round(err: &Error) {
    tracing::warn!(error = %err, "pruning traces failed; retrying next round");
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::memory::MemoryTraceStore;

    #[test]
    fn the_cutoff_is_now_minus_the_age_and_never_before_the_epoch() {
        let policy = RetentionPolicy::new(Duration::from_secs(10)).unwrap();
        let now = UNIX_EPOCH + Duration::from_secs(25);
        assert_eq!(cutoff(&policy, now), UnixNanos(15_000_000_000));
        assert_eq!(cutoff(&policy, UNIX_EPOCH), UnixNanos(0));
    }

    #[tokio::test]
    async fn a_slow_call_times_out() {
        let slow = std::future::pending::<Result<()>>();
        let err = timed(Duration::from_millis(10), slow).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Timeout);
        assert!(std::error::Error::source(&err).is_some());
    }

    #[tokio::test]
    async fn a_round_prunes_past_one_batch_and_keeps_recent_traces() {
        use krusta_core::id::TenantId;
        use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId};

        let span = |trace: u128, start: u64| SpanRecord {
            trace_id: TraceId::from_u128(trace),
            span_id: SpanId::from_u64(1),
            parent_span_id: None,
            name: "s".to_owned(),
            kind: SpanKind::Custom,
            start_time_unix_nano: UnixNanos(start),
            end_time_unix_nano: UnixNanos(start),
            status: SpanStatus::Unset,
            attributes: serde_json::Map::new(),
        };
        let store = MemoryTraceStore::new(3000).unwrap();
        let old: Vec<_> = (1..=2500).map(|t| span(t, 1)).collect();
        let tenant = TenantId::local();
        for chunk in old.chunks(1000) {
            store.write_spans(&tenant, chunk).await.unwrap();
        }
        let now = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        store
            .write_spans(&tenant, &[span(9999, now)])
            .await
            .unwrap();
        let policy = RetentionPolicy::new(Duration::from_secs(3600)).unwrap();
        assert_eq!(prune_round(&store, &policy).await.unwrap(), 2500);
        let recent = TraceId::from_u128(9999);
        assert!(store.get_trace(&tenant, &recent).await.unwrap().is_some());
    }
}
