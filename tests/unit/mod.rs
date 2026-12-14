#![allow(deprecated)]
// `HttpResponse` and `APIClient` carry a permit type with a significant `Drop`.
#![allow(clippy::significant_drop_tightening)]

#[cfg(feature = "audit-core")]
mod audit;
mod client_tests;
mod cookie_tests;
mod options_tests;
mod request_tests;
mod retry_tests;
mod support;
mod transport_tests;
mod types_tests;
