use crate::types::{AuditConfig, AuditMetadata, Method};
use crate::unit_tests::support::{TestResult, is_child, run_child};

/// `(audit name, uri, root path, method, kind, the object path)`, with the date,
/// the timestamp and the request id fixed.
#[allow(clippy::type_complexity)]
const LAYOUTS: &[(&str, &str, Option<&str>, Method, &str, &str)] = &[
    (
        "name",
        "//a//b/",
        None,
        Method::Put,
        "request",
        "2026/01/02/name/a/b/PUT_260102_030405_0123456789ab_request.txt",
    ),
    (
        "name",
        "//a//b/",
        Some("/root/x/"),
        Method::Get,
        "response",
        "root/x/2026/01/02/name/a/b/GET_260102_030405_0123456789ab_response.txt",
    ),
    // A request to `/` has an empty URI path; that must not leave `//` in the key.
    (
        "nvd_saml",
        "/",
        None,
        Method::Post,
        "request",
        "2026/01/02/nvd_saml/POST_260102_030405_0123456789ab_request.txt",
    ),
    (
        "nvd_saml",
        "/v1/items/",
        None,
        Method::Get,
        "response",
        "2026/01/02/nvd_saml/v1/items/GET_260102_030405_0123456789ab_response.txt",
    ),
    // The object storage client refuses dots, `?` and `#`.
    (
        "/na?me//",
        "/a/../b/./%2e%2E/c",
        Some("s3://bucket"),
        Method::Get,
        "request",
        "s3://bucket/2026/01/02/na_me/a/b/%252e%252E/c/GET_260102_030405_0123456789ab_request.txt",
    ),
    // Escapes stay as they are, unless the store could not decode them.
    (
        "%41",
        "/a%20b/%C5%BE/c%2Fd/%FF/%0a",
        None,
        Method::Get,
        "request",
        "2026/01/02/%41/a%20b/%C5%BE/c%2Fd/%25FF/%250a/GET_260102_030405_0123456789ab_request.txt",
    ),
    // A root of slashes only is no root.
    (
        "name",
        "/a",
        Some("///"),
        Method::Get,
        "request",
        "2026/01/02/name/a/GET_260102_030405_0123456789ab_request.txt",
    ),
    // A root that is a URL is not repeated.
    (
        "sl_portal",
        "/system/login",
        Some("s3://default/audit"),
        Method::Post,
        "response",
        "s3://default/audit/2026/01/02/sl_portal/system/login/POST_260102_030405_0123456789ab_response.txt",
    ),
];

#[test]
fn the_audit_path_layout_is_unchanged() {
    for (name, uri, root, method, kind, expected) in LAYOUTS {
        let mut meta = AuditMetadata::new(*name, uri);
        meta.date_path = "2026/01/02".into();
        meta.timestamp = "260102_030405".into();
        meta.request_id = "0123456789ab".into();
        let meta = meta.with_root_path(root.map(Into::into));
        assert_eq!(meta.path(*method, kind), *expected, "{name} {uri} {root:?}");
    }
}

#[test]
fn the_request_id_is_twelve_lowercase_hex_digits() {
    let meta = AuditMetadata::new("n", "/u");
    assert_eq!(meta.request_id.len(), 12);
    assert!(
        meta.request_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
}

#[test]
fn test_audit_metadata() {
    let meta = AuditMetadata::new("test-audit", "/some/path?query=1");
    assert_eq!(meta.audit_name, "test-audit");
    assert_eq!(meta.uri_path, "some/path?query=1");
    assert_ne!(meta.date_path, "");
    assert_ne!(meta.timestamp, "");
    assert_ne!(meta.request_id, "");
    let path = meta.path(Method::Get, "request");
    assert_eq!(
        path,
        format!(
            "{}/test-audit/some/path/GET_{}_{}_request.txt",
            meta.date_path, meta.timestamp, meta.request_id
        )
    );
}

#[tokio::test]
async fn the_root_path_comes_from_the_environment() -> TestResult {
    if !is_child() {
        return run_child("the_root_path_comes", "API_CLIENT_AUDIT_PATH", "s3://b/a").await;
    }
    assert_eq!(AuditConfig::new("t").path.as_deref(), Some("s3://b/a"));
    Ok(())
}
