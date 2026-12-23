use crate::audit::{Auditor, ObjectStorageAuditor};
use crate::unit_tests::support::{ok, serve};
use crate::{APIClient, AuditConfig, AuditMetadata, Method};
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

/// The files below `dir`, at any depth.
fn files(dir: &std::path::Path) -> usize {
    let entries = std::fs::read_dir(dir).expect("dir").flatten();
    entries
        .map(|e| {
            if e.path().is_dir() {
                files(&e.path())
            } else {
                1
            }
        })
        .sum()
}

/// A call whose URI has a query, which an object URL cannot hold: both of its
/// records are stored.
#[tokio::test]
async fn both_records_of_a_uri_with_a_query_are_stored() {
    let server = serve(|_, _| ok("x")).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let osc = object_storage_client::ObjectStorageClient::new();
    let client = APIClient::new(&server.url)
        .with_auditor(Arc::new(ObjectStorageAuditor::new(osc)))
        .build()
        .expect("client");
    let audit = AuditConfig::new("n").with_path(format!("file://{}", dir.path().display()));
    let call = client.get("/items?page=a/b#top").audit(audit).send();
    call.await.expect("send").bytes().await.expect("body");
    client.flush_audit().await;
    assert_eq!(files(dir.path()), 2);
}

/// The store takes the key of a record whatever its name and its URI hold, and
/// it stays below the root: a key that is refused is a record that is lost.
#[tokio::test]
async fn every_name_and_uri_gives_a_key_the_store_takes() {
    let auditor = ObjectStorageAuditor::new(object_storage_client::ObjectStorageClient::new());
    let dir = tempfile::tempdir().expect("tempdir");
    let mut parts: Vec<String> = (0..=u8::MAX).map(|b| format!("a%{b:02x}b")).collect();
    parts.extend((0..=u8::MAX).map(|b| format!("a{}b", char::from(b))));
    let odd = [
        "",
        "/",
        "//a//",
        "..",
        "/../..",
        "%2e%2E",
        "%2F..%2F..",
        "..\\..",
        "%",
        "%2",
        "a%2F",
        " ",
        "~",
        "s3://b/../k",
        "\u{17e}\u{101}",
    ];
    parts.extend(odd.map(Into::into));
    parts.extend([300, 5000].map(|n| "\u{17e}".repeat(n)));
    parts.push("segment/".repeat(1000));
    for (i, part) in parts.iter().enumerate() {
        for (name, uri) in [(part.as_str(), "/u"), ("n", part.as_str()), (part, part)] {
            let root = dir.path().join(format!("{i}"));
            let meta = AuditMetadata::new(name, uri)
                .with_root_path(Some(format!("file://{}", root.display())));
            let key = meta.path(Method::Get, "request");
            // The limit of S3.
            let bytes = percent_encoding::percent_decode_str(&key).count();
            assert!(bytes <= 1024, "{bytes} bytes");
            let stored = auditor.write_audit_data(&key, b"data").await;
            assert!(stored.is_ok(), "{name:?} {uri:?}: {stored:?}");
            assert_eq!(files(&root), 1, "{name:?} {uri:?}: {key}");
            std::fs::remove_dir_all(&root).expect("remove");
        }
    }
}
