use crate::APIClient;
use crate::audit::{Auditor, ObjectStorageAuditor};
use std::sync::Arc;

#[tokio::test]
async fn test_object_storage_auditor_write() {
    // Written below a temporary directory: a relative name would land in the
    // working directory.
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("test.txt");
    let client = object_storage_client::ObjectStorageClient::new();
    let auditor = ObjectStorageAuditor::new(client);
    let result = auditor
        .write_audit_data(&file.display().to_string(), b"data")
        .await;
    assert!(result.is_ok());
    assert_eq!(std::fs::read(&file).expect("written"), b"data");
}

#[test]
fn test_object_storage_auditor_usage_pattern() -> Result<(), crate::APIClientError> {
    let sl_portal_base_url = "https://example.com";

    let osc = object_storage_client::ObjectStorageClient::new();
    let auditor = ObjectStorageAuditor::new(osc);
    let _api_client = APIClient::new(sl_portal_base_url)
        .with_auditor(Arc::new(auditor))
        .max_concurrent(Some(8))
        .timeout_secs(10)
        .build()?;

    Ok(())
}

#[test]
fn only_a_backend_that_streams_is_said_to_stream_bodies() {
    let auditor = ObjectStorageAuditor::new(object_storage_client::ObjectStorageClient::new());
    assert!(auditor.streams_bodies("s3://bucket/key.txt"));
    assert!(auditor.streams_bodies("/tmp/audit/key.txt"));
    // The http(s) backend buffers the whole object.
    assert!(!auditor.streams_bodies("http://host/key.txt"));
    assert!(!auditor.streams_bodies("HTTPS://host/key.txt"));
}

/// The store's error reaches whoever wrote: the layer, or a `BackgroundAuditor`.
#[tokio::test]
async fn a_write_the_store_refuses_is_an_error() {
    let auditor = ObjectStorageAuditor::new(object_storage_client::ObjectStorageClient::new());
    let path = "nosuch://bucket/key.txt";
    assert!(auditor.write_audit_data(path, b"data").await.is_err());
    let chunks = vec![bytes::Bytes::from_static(b"data")];
    assert!(auditor.write_audit_chunks(path, chunks).await.is_err());
    let body = Box::pin(futures::stream::iter([Ok(bytes::Bytes::from_static(b"d"))]));
    assert!(auditor.write_audit_stream(path, body).await.is_err());
}
