//! Cloudflare backends for Krusta, for apps running **outside** Workers (servers, CLIs,
//! sandboxes) and talking to Cloudflare over its public APIs.
//!
//! | Type | Trait | Service and API |
//! |---|---|---|
//! | [`D1Store`] | [`ThreadStore`](krusta_core::connector::ThreadStore) + [`RunStore`](krusta_core::connector::RunStore) | D1, REST `query` endpoint |
//! | [`R2BlobStore`] | [`BlobStore`](krusta_core::connector::BlobStore) | R2, S3-compatible API (`SigV4`) |
//! | [`VectorizeStore`] | [`VectorStore`](krusta_core::connector::VectorStore) | Vectorize v2, REST |
//!
//! All of them share one [`CloudflareClient`] (account id, API token, connection pool).
//! R2 uses its own S3 credentials ([`R2Credentials`]).
//!
//! Errors: HTTP 401/403 become `unauthorized`, 404 `not_found`, 429 `rate_limited`, and
//! 5xx or network failures `backend` (retryable).
//!
//! ```no_run
//! use std::time::Duration;
//! use krusta_cloudflare::{CloudflareClient, D1Store, R2BlobStore, R2Credentials, VectorizeStore};
//!
//! # async fn demo() -> krusta_core::Result<()> {
//! // CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN.
//! let client = CloudflareClient::from_env()?;
//!
//! let store = D1Store::new(client.clone(), "your-d1-database-id")?;
//! store.migrate().await?;
//!
//! // CLOUDFLARE_R2_ACCESS_KEY_ID and CLOUDFLARE_R2_SECRET_ACCESS_KEY.
//! let blobs = R2BlobStore::new(client.clone(), R2Credentials::from_env()?, "my-bucket")?;
//!
//! let vectors = VectorizeStore::new(client).with_mutation_wait(Duration::from_secs(60))?;
//! # let _ = (blobs, vectors);
//! # Ok(())
//! # }
//! ```

mod client;
mod d1;
mod r2;
mod sigv4;
mod vectorize;

pub use client::{
    CloudflareClient, DEFAULT_API_BASE, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT,
    ENV_ACCOUNT_ID, ENV_API_TOKEN, MAX_RESPONSE_BYTES,
};
pub use d1::D1Store;
pub use r2::{
    DEFAULT_MAX_OBJECT_BYTES, ENV_R2_ACCESS_KEY_ID, ENV_R2_SECRET_ACCESS_KEY, R2BlobStore,
    R2Credentials,
};
pub use vectorize::{MAX_METADATA_INDEXES, MAX_TOP_K, MetadataIndexType, VectorizeStore};
