//! An HTTP client over `reqwest`: a request builder ([`APIClient`]), a
//! concurrency limit, retries ([`RetryPolicy`]) and, with the `audit-core`
//! feature, a record of every audited request and response.

#[cfg(feature = "audit-core")]
pub mod audit;
pub mod builder;
mod client;
mod cookies;
mod execute;
mod legacy;
mod request_builder;
mod retry;
mod transport;
pub mod types;

#[cfg(test)]
#[path = "../tests/unit/mod.rs"]
mod unit_tests;

#[cfg(feature = "audit")]
pub use crate::audit::ObjectStorageAuditor;
#[cfg(feature = "audit-core")]
pub use crate::audit::{Auditor, BackgroundAuditor, BackgroundOptions};
pub use crate::builder::{APIClientBuilder, RedirectPolicy};
pub use crate::client::APIClient;
pub(crate) use crate::client::ClientInner;
pub use crate::request_builder::RequestBuilder;
pub use crate::retry::RetryPolicy;
pub use crate::types::{APIClientError, Headers, HttpResponse, Method, StatusCode};
#[cfg(feature = "audit-core")]
pub use crate::types::{AuditConfig, AuditMetadata};

/// Compiles the examples of the README.
#[cfg(all(doctest, feature = "audit"))]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;
