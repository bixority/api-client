use crate::types::{AuditConfig, Method, key_stem, new_key_stem};
use crate::unit_tests::support::{TestResult, is_child, run_child};
use chrono::{TimeZone, Utc};

/// `(audit name, uri, root path, method, the start of the object path)`, with
/// the time and the request id fixed.
#[allow(clippy::type_complexity)]
const LAYOUTS: &[(&str, &str, Option<&str>, Method, &str)] = &[
    (
        "name",
        "//a//b/",
        None,
        Method::Put,
        "2026/01/02/name/a/b/PUT_260102_030405_0123456789ab_",
    ),
    (
        "name",
        "//a//b/",
        Some("/root/x/"),
        Method::Get,
        "/root/x/2026/01/02/name/a/b/GET_260102_030405_0123456789ab_",
    ),
    // A request to `/` has an empty URI path; that must not leave `//` in the key.
    (
        "nvd_saml",
        "/",
        None,
        Method::Post,
        "2026/01/02/nvd_saml/POST_260102_030405_0123456789ab_",
    ),
    (
        "nvd_saml",
        "/v1/items/",
        None,
        Method::Get,
        "2026/01/02/nvd_saml/v1/items/GET_260102_030405_0123456789ab_",
    ),
    // The object storage client refuses dots, `?` and `#`.
    (
        "/na?me//",
        "/a/../b/./%2e%2E/c",
        Some("s3://bucket"),
        Method::Get,
        "s3://bucket/2026/01/02/na_me/a/b/%252e%252E/c/GET_260102_030405_0123456789ab_",
    ),
    // Escapes stay as they are, unless the store could not decode them.
    (
        "%41",
        "/a%20b/%C5%BE/c%2Fd/%FF/%0a",
        None,
        Method::Get,
        "2026/01/02/%41/a%20b/%C5%BE/c%2Fd/%25FF/%250a/GET_260102_030405_0123456789ab_",
    ),
    // A root of slashes only is no root.
    (
        "name",
        "/a",
        Some("///"),
        Method::Get,
        "2026/01/02/name/a/GET_260102_030405_0123456789ab_",
    ),
    // A root that is a URL is not repeated.
    (
        "sl_portal",
        "/system/login",
        Some("s3://default/audit"),
        Method::Post,
        "s3://default/audit/2026/01/02/sl_portal/system/login/POST_260102_030405_0123456789ab_",
    ),
];

#[test]
fn the_audit_path_layout_is_unchanged() {
    let now = Utc
        .with_ymd_and_hms(2026, 1, 2, 3, 4, 5)
        .single()
        .expect("time");
    for (name, uri, root, method, expected) in LAYOUTS {
        let stem = key_stem(*root, name, uri, *method, now, "0123456789ab");
        assert_eq!(stem, *expected, "{name} {uri} {root:?}");
    }
}

#[test]
fn the_request_id_is_twelve_lowercase_hex_digits() {
    let stem = new_key_stem(None, "n", "/u", Method::Get);
    let id = stem.strip_suffix('_').and_then(|s| s.rsplit('_').next());
    let id = id.expect("id");
    assert_eq!(id.len(), 12);
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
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
