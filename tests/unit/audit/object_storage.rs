use crate::audit::{Auditor, ObjectStorageAuditor};
use crate::types::new_key_stem;
use crate::unit_tests::support::{ok, serve};
use crate::{APIClient, AuditConfig, Method};
use bytes::Bytes;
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
        .write_audit_chunks(&file.display().to_string(), vec![Bytes::from("data")])
        .await;
    assert!(result.is_ok());
    assert_eq!(std::fs::read(&file).expect("written"), b"data");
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

/// The store's error reaches the layer.
#[tokio::test]
async fn a_write_the_store_refuses_is_an_error() {
    let auditor = ObjectStorageAuditor::new(object_storage_client::ObjectStorageClient::new());
    let path = "nosuch://bucket/key.txt";
    let chunks = vec![Bytes::from_static(b"data")];
    assert!(auditor.write_audit_chunks(path, chunks).await.is_err());
    let body = Box::pin(futures::stream::iter([Ok(Bytes::from_static(b"d"))]));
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
    // The root as a URL and as a plain absolute path.
    let root = dir.path().display();
    for (path, files_now) in [(format!("file://{root}"), 2), (root.to_string(), 4)] {
        let audit = AuditConfig::new("n").with_path(path);
        let call = client.get("/items?page=a/b#top").audit(audit).send();
        call.await.expect("send").bytes().await.expect("body");
        client.flush_audit().await;
        assert_eq!(files(dir.path()), files_now);
    }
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
            let url = format!("file://{}", root.display());
            let key = new_key_stem(Some(&url), name, uri, Method::Get) + "response_partial.txt";
            // The limit of S3.
            let bytes = percent_encoding::percent_decode_str(&key).count();
            assert!(bytes <= 1024, "{bytes} bytes");
            let stored = auditor
                .write_audit_chunks(&key, vec![Bytes::from("data")])
                .await;
            assert!(stored.is_ok(), "{name:?} {uri:?}: {stored:?}");
            assert_eq!(files(&root), 1, "{name:?} {uri:?}: {key}");
            std::fs::remove_dir_all(&root).expect("remove");
        }
    }
}

/// Records go through whatever client the auditor holds, so an encrypting one
/// leaves nothing readable in the store.
#[tokio::test]
async fn an_encrypted_client_stores_sealed_records() {
    use object_storage_client::EncryptedObjectStorageClient;
    use object_storage_client::encryption::{EncryptionConfig, Keyring, new_keyring};

    let dir = tempfile::tempdir().expect("tempdir");
    let url = format!("file://{}/a.txt", dir.path().display());
    let keyring = new_keyring("t", chrono::NaiveDate::default()).expect("keyring");
    let keys = Keyring::parse(&keyring).expect("keys");
    let store = EncryptedObjectStorageClient::new(EncryptionConfig::new(Arc::new(keys)));
    let auditor = ObjectStorageAuditor::new(store.clone());
    let pieces = ["secret ", "record"].map(Bytes::from).to_vec();
    auditor
        .write_audit_chunks(&url, pieces)
        .await
        .expect("write");

    let raw = std::fs::read(dir.path().join("a.txt")).expect("file");
    assert!(!raw.windows(6).any(|w| w == b"secret" || w == b"record"));
    assert_eq!(store.get(&url).await.expect("get"), "secret record");
}
