//! Regression tests from adversarial round 3 (build 72b17a36): the storage group.
//! One module of the single server integration-test binary (see main.rs).

use std::net::SocketAddr;
use std::sync::Arc;

use axum::http::StatusCode;
use rtdb_server::config::HotConfig;
use serde_json::json;

use crate::common::{admin_post, fresh_db, spawn_app, test_hot, test_state};

async fn mint_token(addr: SocketAddr, db: &str, name: &str) -> String {
    let resp = admin_post(addr, "/admin/mint-token", json!({"db": db, "name": name})).await;
    assert_eq!(resp.status(), StatusCode::OK);
    resp.json::<serde_json::Value>().await.expect("json")["token"]
        .as_str()
        .expect("token")
        .to_string()
}

async fn upload(
    addr: SocketAddr,
    db: &str,
    token: &str,
    content_type: &str,
    body: Vec<u8>,
) -> (StatusCode, serde_json::Value) {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{db}"))
        .bearer_auth(token)
        .header("content-type", content_type)
        .body(body)
        .send()
        .await
        .expect("upload");
    let status = resp.status();
    let body = resp.json::<serde_json::Value>().await.expect("json");
    (status, body)
}

fn random_bytes(len: usize) -> Vec<u8> {
    let seed = uuid::Uuid::new_v4();
    (0..len)
        .map(|j| {
            seed.as_bytes()[j % 16]
                .wrapping_add((j / 64) as u8)
                .wrapping_mul(31)
        })
        .collect()
}

// RT-055: a same-owner dedup hit answered the new request's Content-Type while
// the stored row kept and served the first one. The upload response now
// describes the stored row.
#[tokio::test]
async fn rt055_dedup_hit_reports_the_stored_content_type() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db, "rt055").await;

    let payload = b"same-bytes-rt055".to_vec();
    let (status, first) = upload(addr, &db, &token, "text/plain", payload.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let (status, second) = upload(addr, &db, &token, "application/json", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second["id"], first["id"], "same owner dedups to one id");
    assert_eq!(second["contentType"], json!("text/plain"));

    let id = first["id"].as_str().expect("id");
    let meta: serde_json::Value = reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}/metadata"))
        .bearer_auth(&token)
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(meta["contentType"], second["contentType"]);
    Ok(())
}

// RT-057: re-uploading bytes the same owner already stored adds nothing, so it
// is never charged against the quota. A genuinely new body still is.
#[tokio::test]
async fn rt057_same_owner_reupload_is_not_charged_against_the_quota() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db, "rt057-a").await;
    let other = mint_token(addr, &db, "rt057-b").await;
    let cap: u64 = 1024 * 1024;
    state.runtime.hot.store(Arc::new(HotConfig {
        max_storage_bytes_per_db: cap,
        ..test_hot()
    }));

    let blob = random_bytes(600_000);
    let (status, first) = upload(addr, &db, &token, "application/octet-stream", blob.clone()).await;
    assert_eq!(status, StatusCode::OK, "{first}");

    // Same owner, same bytes: dedup hit, 200 with the existing id.
    let (status, again) = upload(addr, &db, &token, "application/octet-stream", blob.clone()).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["id"], first["id"]);

    // A different owner's identical bytes store a real second row, so they
    // are charged and refused.
    let (status, denied) = upload(addr, &db, &other, "application/octet-stream", blob).await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{denied}");
    assert_eq!(denied["code"], json!("QUOTA_EXCEEDED"));

    // New bytes from the same owner are still refused.
    let (status, denied) = upload(
        addr,
        &db,
        &token,
        "application/octet-stream",
        random_bytes(600_000),
    )
    .await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{denied}");

    // A body larger than anything the owner stored cannot be a dedup hit and
    // is refused without being read to the end.
    let (status, denied) = upload(
        addr,
        &db,
        &token,
        "application/octet-stream",
        random_bytes(900_000),
    )
    .await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{denied}");

    let used = rtdb_server::quota::UsageCache::measure(&state.pool, &db).await?;
    assert!(
        (used as u64) <= cap,
        "stored {used} bytes against a {cap} cap"
    );
    Ok(())
}

fn png_bytes() -> Vec<u8> {
    let img =
        image::RgbImage::from_fn(64, 64, |x, y| image::Rgb([(x * 4) as u8, (y * 4) as u8, 9]));
    let mut out = Vec::new();
    image::DynamicImage::ImageRgb8(img)
        .write_to(&mut std::io::Cursor::new(&mut out), image::ImageFormat::Png)
        .expect("encode png");
    out
}

// RT-071: a truncated PNG or WebP served with a transform answered 500
// INTERNAL while truncated GIF and JPEG were passed through. Every codec now
// serves the stored bytes raw, on the public and the authed route.
#[tokio::test]
async fn rt071_truncated_png_and_webp_with_a_transform_never_answer_500() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = fresh_db(&state).await;
    let token = mint_token(addr, &db, "rt071").await;

    let png = png_bytes();
    let webp: &[u8] = b"RIFF\x1a\x00\x00\x00WEBPVP8L\x0d\x00\x00\x00\x2f\x00\x00\x00\x10\x07\x10";
    let mut cases: Vec<(&str, Vec<u8>)> = Vec::new();
    for cut in [1, 8, png.len() / 2] {
        cases.push(("image/png", png[..cut].to_vec()));
    }
    for cut in [1, 8, 17] {
        cases.push(("image/webp", webp[..cut].to_vec()));
    }
    cases.push(("image/gif", b"GIF87a".to_vec()));
    cases.push(("image/jpeg", vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00]));

    let client = reqwest::Client::new();
    for (content_type, body) in cases {
        let (status, up) = upload(addr, &db, &token, content_type, body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{content_type} len={}", body.len());
        let id = up["id"].as_str().expect("id");

        let public = client
            .get(format!("http://{addr}/storage/{id}?w=8"))
            .send()
            .await?;
        assert_eq!(
            public.status(),
            StatusCode::OK,
            "public {content_type} len={}",
            body.len()
        );
        assert_eq!(public.bytes().await?.as_ref(), &body[..]);

        let authed = client
            .get(format!("http://{addr}/api/storage/{db}/{id}?w=8"))
            .bearer_auth(&token)
            .send()
            .await?;
        assert_eq!(
            authed.status(),
            StatusCode::OK,
            "authed {content_type} len={}",
            body.len()
        );
        assert_eq!(authed.bytes().await?.as_ref(), &body[..]);
    }
    Ok(())
}
