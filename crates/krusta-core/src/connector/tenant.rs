//! Tenant prefixes for [`Cache`] keys and [`Queue`] names (RFC 0011).
//!
//! A cache or a queue backend is shared by every tenant, so its keys and queue names carry
//! the tenant. The prefix is added here, never by application code: wrap the backend in a
//! [`TenantCache`] or a [`TenantQueue`] for the caller's tenant, and every key or queue
//! name of one tenant stays apart from another's. A shared backend is then only used
//! through the wrappers: a raw key `acme/k` is the same entry as tenant `acme`'s key `k`.
//! The prefix adds up to 129 bytes to each key, which counts toward a backend's key limit.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;

use super::cache::Cache;
use super::queue::{Lease, NewJob, Queue};
use crate::error::Result;
use crate::id::{JobId, TenantId};

/// `tenant/name`: the key or queue name `name` of `tenant` in a shared backend.
///
/// `/` is not allowed in a [`TenantId`], so two tenants never give the same prefixed
/// name, even when one tenant id is a prefix of another.
///
/// ```
/// use krusta_core::connector::tenant_key;
/// use krusta_core::id::TenantId;
///
/// let acme = TenantId::try_from("acme")?;
/// assert_eq!(tenant_key(&acme, "session:1"), "acme/session:1");
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn tenant_key(tenant: &TenantId, name: &str) -> String {
    format!("{tenant}/{name}")
}

/// A [`Cache`] that keeps the keys of one tenant: every key is stored as
/// [`tenant_key`]`(tenant, key)` in the wrapped cache.
///
/// ```
/// use krusta_core::connector::{Cache, TenantCache};
/// use krusta_core::id::TenantId;
/// use krusta_core::memory::MemoryCache;
/// use std::sync::Arc;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> krusta_core::Result<()> {
///     let shared = Arc::new(MemoryCache::new());
///     let acme = TenantCache::new(Arc::clone(&shared), TenantId::try_from("acme")?);
///     let globex = TenantCache::new(Arc::clone(&shared), TenantId::try_from("globex")?);
///     acme.set("plan", b"pro".to_vec(), None).await?;
///     assert_eq!(acme.get("plan").await?, Some(b"pro".to_vec()));
///     assert_eq!(globex.get("plan").await?, None);
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct TenantCache<C> {
    inner: C,
    tenant: TenantId,
}

impl<C> TenantCache<C> {
    /// `inner` seen by `tenant` only.
    pub fn new(inner: C, tenant: TenantId) -> Self {
        Self { inner, tenant }
    }

    /// The tenant whose keys this cache keeps.
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }
}

// Hand-written: the wrapped backend need not be `Debug` (an `Arc<dyn Cache>` is not).
impl<C> fmt::Debug for TenantCache<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantCache")
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<C: Cache> Cache for TenantCache<C> {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.inner.get(&tenant_key(&self.tenant, key)).await
    }

    async fn set(&self, key: &str, value: Vec<u8>, ttl: Option<Duration>) -> Result<()> {
        self.inner
            .set(&tenant_key(&self.tenant, key), value, ttl)
            .await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(&tenant_key(&self.tenant, key)).await
    }
}

/// A [`Queue`] that keeps the queues of one tenant: every queue name is
/// [`tenant_key`]`(tenant, queue)` in the wrapped queue backend.
///
/// Jobs and leases come back with the queue name as given, without the tenant, so a
/// worker sees the same names it enqueued to. `ack` and `nack` send the lease under this
/// tenant's queue name, so a lease of another tenant fails as long as the backend matches
/// a lease on its queue as well as its job id and token (`MemoryQueue` does).
///
/// ```
/// use std::time::Duration;
///
/// use krusta_core::connector::{NewJob, Queue, TenantQueue};
/// use krusta_core::id::TenantId;
/// use krusta_core::memory::MemoryQueue;
/// use std::sync::Arc;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> krusta_core::Result<()> {
///     let shared = Arc::new(MemoryQueue::new());
///     let acme = TenantQueue::new(Arc::clone(&shared), TenantId::try_from("acme")?);
///     let globex = TenantQueue::new(Arc::clone(&shared), TenantId::try_from("globex")?);
///     let job = NewJob { payload: serde_json::json!({ "n": 1 }), run_at: None };
///     acme.enqueue("emails", job).await?;
///     assert!(globex.reserve("emails", Duration::from_secs(30)).await?.is_none());
///     let lease = acme.reserve("emails", Duration::from_secs(30)).await?.expect("a job");
///     assert_eq!(lease.job.queue, "emails");
///     acme.ack(&lease).await?;
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct TenantQueue<Q> {
    inner: Q,
    tenant: TenantId,
}

impl<Q> TenantQueue<Q> {
    /// `inner` seen by `tenant` only.
    pub fn new(inner: Q, tenant: TenantId) -> Self {
        Self { inner, tenant }
    }

    /// The tenant whose queues this backend keeps.
    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    /// `lease` as the wrapped backend gave it: with the tenant in its queue name.
    fn inner_lease(&self, lease: &Lease) -> Lease {
        let mut inner = lease.clone();
        inner.job.queue = tenant_key(&self.tenant, &lease.job.queue);
        inner
    }
}

// Hand-written: the wrapped backend need not be `Debug` (an `Arc<dyn Queue>` is not).
impl<Q> fmt::Debug for TenantQueue<Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantQueue")
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<Q: Queue> Queue for TenantQueue<Q> {
    async fn enqueue(&self, queue: &str, job: NewJob) -> Result<JobId> {
        self.inner
            .enqueue(&tenant_key(&self.tenant, queue), job)
            .await
    }

    async fn reserve(&self, queue: &str, visibility: Duration) -> Result<Option<Lease>> {
        let lease = self
            .inner
            .reserve(&tenant_key(&self.tenant, queue), visibility)
            .await?;
        Ok(lease.map(|mut lease| {
            queue.clone_into(&mut lease.job.queue);
            lease
        }))
    }

    async fn ack(&self, lease: &Lease) -> Result<()> {
        self.inner.ack(&self.inner_lease(lease)).await
    }

    async fn nack(&self, lease: &Lease, delay: Duration) -> Result<()> {
        self.inner.nack(&self.inner_lease(lease), delay).await
    }
}

// Shared handles are `Send + Sync` (rule 35).
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TenantCache<std::sync::Arc<dyn Cache>>>();
    assert_send_sync::<TenantQueue<std::sync::Arc<dyn Queue>>>();
};

#[cfg(all(test, feature = "memory"))]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::memory::{MemoryCache, MemoryQueue};

    #[expect(clippy::unwrap_used, reason = "a test helper fails loudly")]
    fn tenant(id: &str) -> TenantId {
        TenantId::try_from(id).unwrap()
    }

    /// Tenant `a`'s key `b/k` and tenant `a.b`'s key `k` never meet, nor does a tenant
    /// share a key with the unwrapped cache.
    #[tokio::test]
    async fn cache_keys_stay_in_their_tenant() {
        let shared = Arc::new(MemoryCache::new());
        let a = TenantCache::new(Arc::clone(&shared), tenant("a"));
        let ab = TenantCache::new(Arc::clone(&shared), tenant("a.b"));
        a.set("b/k", b"a".to_vec(), None).await.unwrap();
        ab.set("k", b"ab".to_vec(), None).await.unwrap();
        assert_eq!(a.get("b/k").await.unwrap(), Some(b"a".to_vec()));
        assert_eq!(ab.get("k").await.unwrap(), Some(b"ab".to_vec()));
        assert_eq!(shared.get("b/k").await.unwrap(), None);
        ab.delete("k").await.unwrap();
        assert_eq!(a.get("b/k").await.unwrap(), Some(b"a".to_vec()));
    }

    /// A lease reserved through the wrapper is acked and nacked through it, with the
    /// queue name the worker used.
    #[tokio::test]
    async fn queues_stay_in_their_tenant_and_leases_round_trip() {
        let shared = Arc::new(MemoryQueue::new());
        let acme = TenantQueue::new(Arc::clone(&shared), tenant("acme"));
        let globex = TenantQueue::new(Arc::clone(&shared), tenant("globex"));
        let job = || NewJob {
            payload: serde_json::json!({}),
            run_at: None,
        };
        acme.enqueue("q", job()).await.unwrap();
        let visibility = Duration::from_secs(30);
        assert!(globex.reserve("q", visibility).await.unwrap().is_none());
        assert!(shared.reserve("q", visibility).await.unwrap().is_none());

        let lease = acme.reserve("q", visibility).await.unwrap().unwrap();
        assert_eq!(lease.job.queue, "q");
        acme.nack(&lease, Duration::ZERO).await.unwrap();
        let again = acme.reserve("q", visibility).await.unwrap().unwrap();
        assert_eq!(again.job.attempts, 2);
        let err = globex.ack(&again).await.unwrap_err();
        assert_eq!(err.code(), crate::error::ErrorCode::Conflict);
        let err = globex.nack(&again, Duration::ZERO).await.unwrap_err();
        assert_eq!(err.code(), crate::error::ErrorCode::Conflict);
        acme.ack(&again).await.unwrap();
        assert!(acme.reserve("q", visibility).await.unwrap().is_none());
    }
}
