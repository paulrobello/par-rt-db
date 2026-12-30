//! `rtdb mutate-batch` parses the whole batch before it sends anything.

#![allow(clippy::unwrap_used, clippy::expect_used)]
use assert_cmd::Command;
use predicates::str::contains;
use std::net::TcpListener;

/// Runs a two-entry batch whose second entry carries `extra`, against a
/// listener that never answers, and asserts the refusal left it untouched.
fn refused_without_a_request(extra: &str) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let batch = format!(r#"[{{"txn":{{"steps":[]}}}},{{"txn":{{"steps":[]}},{extra}}}]"#);
    Command::cargo_bin("rtdb")
        .unwrap()
        .args([
            "--url",
            &url,
            "--db",
            "app",
            "--token",
            "t",
            "mutate-batch",
            &batch,
        ])
        .timeout(std::time::Duration::from_secs(120))
        .assert()
        .failure()
        .stderr(contains("entry 1"));
    assert_eq!(
        listener.accept().map(|_| ()).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "a refused batch must not reach the server"
    );
}

#[test]
fn numeric_idempotency_key_is_refused() {
    refused_without_a_request(r#""idempotencyKey":42"#);
}

#[test]
fn misspelled_idempotency_key_is_refused() {
    refused_without_a_request(r#""idempotencykey":"k""#);
}
