use crate::RequestBuilder;
use crate::client::APIClient;
#[cfg(feature = "audit-core")]
use crate::types::AuditConfig;
use crate::types::{APIClientError, Headers, HttpResponse, Method};
use serde::Serialize;
use std::collections::HashMap;

impl APIClient {
    /// Execute an HTTP request against `base_url + uri`.
    ///
    /// Query parameters are appended to the URL; the request is bounded by the
    /// optional concurrency semaphore configured via [`Self::new`].
    ///
    /// Requests are retried under the client's [`RetryPolicy`](crate::RetryPolicy).
    ///
    /// With the `audit-core` feature it also takes the `audit` configuration of
    /// the request.
    ///
    /// # Errors
    ///
    /// Returns an error if the URL cannot be parsed, the semaphore is closed,
    /// or the underlying HTTP call fails.
    #[deprecated(
        since = "0.2.0",
        note = "use APIClient::req / get / post / ... and RequestBuilder::send"
    )]
    pub async fn request(
        &self,
        uri: &str,
        method: Method,
        headers: Headers,
        body: Option<Vec<u8>>,
        query_params: Option<&HashMap<String, String>>,
        #[cfg(feature = "audit-core")] audit: Option<AuditConfig>,
    ) -> Result<HttpResponse, APIClientError> {
        let builder = self.legacy_builder(uri, method, headers, body, query_params);
        #[cfg(feature = "audit-core")]
        let builder = match audit {
            Some(audit) => builder.audit(audit),
            None => builder,
        };
        builder.send().await
    }

    /// Execute an HTTP request against `base_url + uri` with a JSON body.
    ///
    /// The body is serialized as JSON and the `Content-Type: application/json` header is set.
    ///
    /// With the `audit-core` feature it also takes the `audit` configuration of
    /// the request.
    ///
    /// # Errors
    ///
    /// Returns an error if serialization fails or the request fails.
    #[deprecated(
        since = "0.2.0",
        note = "use APIClient::req / get / post / ... and RequestBuilder::send"
    )]
    pub async fn request_json<T: Serialize + Sync>(
        &self,
        uri: &str,
        method: Method,
        headers: Headers,
        json: Option<&T>,
        query_params: Option<&HashMap<String, String>>,
        #[cfg(feature = "audit-core")] audit: Option<AuditConfig>,
    ) -> Result<HttpResponse, APIClientError> {
        let body = json
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|e| APIClientError::UnsupportedMethod(format!("Serialization error: {e}")))?;

        let headers = if json.is_some() {
            headers.content_type("application/json")
        } else {
            headers
        };

        let builder = self.legacy_builder(uri, method, headers, body, query_params);
        #[cfg(feature = "audit-core")]
        let builder = match audit {
            Some(audit) => builder.audit(audit),
            None => builder,
        };
        builder.send().await
    }

    /// The request of the 0.1 functions, without the audit configuration.
    fn legacy_builder<'a>(
        &'a self,
        uri: &'a str,
        method: Method,
        headers: Headers,
        body: Option<Vec<u8>>,
        query_params: Option<&HashMap<String, String>>,
    ) -> RequestBuilder<'a> {
        let mut builder = self.req(method, uri).headers(headers);
        if let Some(params) = query_params {
            builder = builder.query(params);
        }
        if let Some(body) = body {
            builder = builder.body(body);
        }
        builder
    }
}
