use super::*;
use crate::unit_tests::support::raw::{raw_server, send_pieces};
use crate::unit_tests::support::{Reply, ok, response, serve};
use std::sync::Arc;

/// Collects the DEBUG events of the current thread as text.
mod capture {
    use std::sync::{Arc, Mutex};
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

    /// Held by a test that captures, so that two of them never register
    /// their subscribers (and rebuild the callsite interests) at once.
    pub static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// The events, and what the target of a captured one starts with.
    #[derive(Clone, Default)]
    pub struct Events(pub Arc<Mutex<Vec<String>>>, &'static str);

    /// Keeps a second subscriber registered for the whole test run. With
    /// only one registered, `tracing` works out the interest of a callsite
    /// first hit by another test thread from that thread's own subscriber
    /// (none), and caches "never" for everyone.
    pub fn keep_two_registered() {
        static KEEP: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        KEEP.get_or_init(|| tracing::Dispatch::new(Events::default()));
    }

    /// Start capturing on this thread, until the guards are dropped.
    pub async fn start() -> (Events, impl Sized) {
        start_for("").await
    }

    /// [`start`], with DEBUG on for one part of the crate only.
    pub async fn start_for(target: &'static str) -> (Events, impl Sized) {
        keep_two_registered();
        let one = ONE_AT_A_TIME.lock().await;
        let events = Events(Arc::default(), target);
        let guard = tracing::subscriber::set_default(events.clone());
        (events, (one, guard))
    }

    struct Text(String);
    impl Visit for Text {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            let _ = write!(self.0, "{}={value:?} ", field.name());
        }
    }

    impl Subscriber for Events {
        fn enabled(&self, of: &Metadata<'_>) -> bool {
            of.target().starts_with(self.1)
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut text = Text(String::new());
            event.record(&mut text);
            self.0.lock().expect("lock").push(text.0);
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }
}

#[tokio::test]
async fn without_a_store_the_debug_log_gets_the_body() {
    let (events, _guards) = capture::start().await;

    let server = serve(|_, _| ok(r#"{"a":1}"#)).await;
    let client = APIClient::new(&server.url).built();
    let (got, _) = call_bytes(&client, AuditConfig::new("t")).await;
    assert_eq!(got, br#"{"a":1}"#);
    settle(&client).await;

    let log = events.0.lock().expect("lock").join("\n");
    assert!(log.contains("response: 200 OK"), "{log}");
    assert!(log.contains("\"a\": 1"), "{log}");
}

#[tokio::test]
async fn without_a_store_an_over_limit_body_is_logged_as_a_head_and_a_note() {
    let (events, _guards) = capture::start().await;

    let known = serve(|_, _| ok("k".repeat(100))).await;
    let client = APIClient::new(&known.url).audit_body_limit(10).built();
    call(&client, AuditConfig::new("t")).await;
    settle(&client).await;

    let url = raw_server(|s| send_pieces(s, 5, 100, Duration::from_millis(1), true)).await;
    let client = APIClient::new(&url).audit_body_limit(10).built();
    call(&client, AuditConfig::new("t")).await;
    settle(&client).await;

    let log = events.0.lock().expect("lock").join("\n");
    assert!(
        log.contains("[body not logged: content-length 100]"),
        "{log}"
    );
    assert!(
        log.contains("[body not logged: over audit_body_limit, 500 bytes seen]"),
        "{log}"
    );
    assert!(!log.contains("kkkk"), "{log}");
}

#[tokio::test]
async fn the_audit_tasks_report_in_debug_events() {
    let (events, _guards) = capture::start().await;

    let server = serve(|_, _| ok("hello")).await;
    let rec = Arc::new(Recorder::default());
    let client = client(&server.url, &rec).built();
    call(&client, AuditConfig::new("t")).await;
    settle(&client).await;

    let log = events.0.lock().expect("lock").clone();
    let call_event = log
        .iter()
        .find(|e| e.contains("body=\"collect\""))
        .unwrap_or_else(|| panic!("{log:?}"));
    assert!(!call_event.contains("response_record_ms"), "{call_event}");
    let audit: Vec<&String> = log.iter().filter(|e| e.contains("outcome=")).collect();
    assert_eq!(audit.len(), 2, "{log:?}");
    assert!(audit.iter().all(|e| e.contains("stored")), "{log:?}");
    assert!(
        audit.iter().any(|e| e.contains("request_record_ms")),
        "{log:?}"
    );
    assert!(
        audit
            .iter()
            .any(|e| e.contains("response_bytes=5") && e.contains("response_record_ms")),
        "{log:?}"
    );
}

#[tokio::test]
async fn the_retry_log_shows_the_path_without_the_query() {
    let (events, _guards) = capture::start().await;

    let server = serve(|n, _| {
        if n == 0 {
            Reply::raw(response("503 Service Unavailable", &[], ""))
        } else {
            ok("done")
        }
    })
    .await;
    let client = APIClient::new(format!("{}/base", server.url)).built();
    let resp = client
        .get("/items?code=secret")
        .query([("token", "secret2")])
        .send()
        .await
        .expect("send");
    assert_eq!(resp.status().as_u16(), 200);

    let log = events.0.lock().expect("lock").join("\n");
    assert!(log.contains("retrying"), "{log}");
    assert!(log.contains("/base/items"), "{log}");
    assert!(!log.contains("secret"), "{log}");
}

#[tokio::test]
async fn a_write_the_auditor_fails_is_reported_as_failed() {
    struct Failing;
    impl crate::audit::Auditor for Failing {
        fn write_audit_chunks(
            &self,
            _path: &str,
            _chunks: Vec<bytes::Bytes>,
        ) -> futures::future::BoxFuture<'static, Result<(), crate::APIClientError>> {
            Box::pin(async { Err(std::io::Error::other("the store is full").into()) })
        }
    }

    let (events, _guards) = capture::start().await;
    let server = serve(|_, _| ok("hello")).await;
    let client = APIClient::new(&server.url)
        .with_auditor(Arc::new(Failing))
        .built();
    call(&client, AuditConfig::new("t")).await;
    settle(&client).await;

    let log = events.0.lock().expect("lock").join("\n");
    assert!(!log.contains("outcome=\"stored\""), "{log}");
    assert_eq!(log.matches("outcome=\"failed\"").count(), 2, "{log}");
    assert_eq!(log.matches("the store is full").count(), 2, "{log}");
}

/// The shipped auditor says when the store refused a record.
#[cfg(feature = "audit")]
#[tokio::test]
async fn a_write_the_object_store_refuses_is_reported_as_failed() {
    use object_storage_client::ObjectStorageClient;

    let (events, _guards) = capture::start().await;
    let server = serve(|_, _| ok("hello")).await;
    let auditor = crate::audit::ObjectStorageAuditor::new(ObjectStorageClient::new());
    let client = APIClient::new(&server.url)
        .with_auditor(Arc::new(auditor))
        .built();
    let cfg = AuditConfig::new("t").with_path("nosuch://bucket");
    call(&client, cfg).await;
    settle(&client).await;

    let log = events.0.lock().expect("lock").join("\n");
    assert!(!log.contains("outcome=\"stored\""), "{log}");
    assert_eq!(log.matches("outcome=\"failed\"").count(), 2, "{log}");
}

/// The body of a response that is retried is logged whole, also when DEBUG is
/// on for the audit alone.
#[tokio::test]
async fn a_retried_body_is_logged_whole_when_only_the_audit_is_logged() {
    let (events, _guards) = capture::start_for("api_client::audit").await;
    let server = serve(|n, _| match n {
        0 => Reply::raw(response("503 Service Unavailable", &[], "come back later")),
        _ => ok("hello"),
    })
    .await;
    let client = APIClient::new(&server.url).built();
    call(&client, AuditConfig::new("t")).await;
    settle(&client).await;
    let log = events.0.lock().expect("lock").join("\n");
    assert!(log.contains("come back later"), "{log}");
    assert!(!log.contains("body incomplete"), "{log}");
}
