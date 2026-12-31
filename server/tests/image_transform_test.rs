//! Integration tests for on-the-fly image transforms on storage serve (ENH-014).
//!
//! These exercise the HTTP wiring only: `serve_public_handler`/`serve_authed_handler`
//! extract query params and route them through `serve_bytes`, which delegates to
//! `TransformCache::get_or_transform` or falls back to a raw passthrough serve.
//! The decode → resize → encode pipeline itself is unit-tested in
//! `src/image_transform.rs`.

use crate::common::{admin_post, spawn_app, test_state, wrap_test_db};
use std::net::SocketAddr;

use axum::http::StatusCode;
use image::{GenericImageView, ImageBuffer, Luma, Rgba};
use serde_json::json;

/// Mint a machine token for `db` via the admin route and return the bare token
/// string. Mirrors the private helper in `storage_test.rs` (private per-file, so
/// duplicated here rather than promoted to `common`).
async fn mint_token(addr: SocketAddr, db: &str) -> String {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({"db": db, "name": "test-token"}),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = resp.json().await.expect("parse mint-token response");
    body["token"].as_str().expect("token").to_string()
}

/// Build a real PNG of `w`x`h` (all transparent), upload it with
/// `content-type: image/png`, return the server-assigned id.
async fn upload_png(addr: &SocketAddr, db: &str, token: &str, w: u32, h: u32) -> String {
    let img: ImageBuffer<Rgba<u8>, Vec<u8>> = ImageBuffer::new(w, h);
    let mut body = Vec::new();
    image::DynamicImage::ImageRgba8(img)
        .write_to(
            &mut std::io::Cursor::new(&mut body),
            image::ImageFormat::Png,
        )
        .expect("encode png");
    upload_png_bytes(addr, db, token, body).await
}

/// Upload an 8-bit grayscale PNG of `w`x`h`: one decoded byte per pixel, so
/// `w`x`h` pixels cost a quarter of the 4-bytes-per-pixel decode budget.
async fn upload_gray_png(addr: &SocketAddr, db: &str, token: &str, w: u32, h: u32) -> String {
    let img: ImageBuffer<Luma<u8>, Vec<u8>> = ImageBuffer::new(w, h);
    let mut body = Vec::new();
    image::DynamicImage::ImageLuma8(img)
        .write_to(
            &mut std::io::Cursor::new(&mut body),
            image::ImageFormat::Png,
        )
        .expect("encode grayscale png");
    upload_png_bytes(addr, db, token, body).await
}

async fn upload_png_bytes(addr: &SocketAddr, db: &str, token: &str, body: Vec<u8>) -> String {
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{db}"))
        .bearer_auth(token)
        .header("content-type", "image/png")
        .body(body)
        .send()
        .await
        .expect("upload");
    assert_eq!(resp.status(), StatusCode::OK);
    resp.json::<serde_json::Value>().await.expect("json")["id"]
        .as_str()
        .expect("id")
        .to_string()
}

/// Create a bare (schema-less) test database. Storage uses its own side table
/// (created by `db::create_database`), so no document schema is needed; using
/// `fresh_db` would unnecessarily push the kanban fixture.
async fn bare_db(state: &rtdb_server::AppState) -> crate::common::TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    rtdb_server::db::create_database(&state.pool, &name)
        .await
        .expect("create database");
    wrap_test_db(name)
}

#[tokio::test]
async fn serve_transform_resizes_png() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let token = mint_token(addr, &db).await;
    let id = upload_png(&addr, &db, &token, 400, 200).await;

    let r = reqwest::get(format!("http://{addr}/storage/{id}?w=100&h=100&fit=cover")).await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers().get("content-type").unwrap(), "image/png");
    assert_eq!(
        r.headers().get("cache-control").unwrap(),
        "public, max-age=31536000, immutable"
    );
    let out = r.bytes().await?;
    assert_eq!(image::load_from_memory(&out)?.dimensions(), (100, 100));
    Ok(())
}

#[tokio::test]
async fn serve_passthrough_when_no_params() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let token = mint_token(addr, &db).await;
    let id = upload_png(&addr, &db, &token, 40, 40).await;

    let r = reqwest::get(format!("http://{addr}/storage/{id}")).await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers().get("content-type").unwrap(), "image/png");
    assert_eq!(
        r.headers().get("cache-control").unwrap(),
        "public, max-age=31536000, immutable"
    );
    Ok(())
}

#[tokio::test]
async fn serve_bad_params_400() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let token = mint_token(addr, &db).await;
    let id = upload_png(&addr, &db, &token, 40, 40).await;

    let r = reqwest::get(format!("http://{addr}/storage/{id}?w=99999")).await?;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = r.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");
    Ok(())
}

#[tokio::test]
async fn serve_non_image_with_params_returns_raw() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let token = mint_token(addr, &db).await;

    let payload = b"definitely not an image";
    let up = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{db}"))
        .bearer_auth(&token)
        .header("content-type", "application/pdf")
        .body(payload.to_vec())
        .send()
        .await?;
    let id = up.json::<serde_json::Value>().await?["id"]
        .as_str()
        .unwrap()
        .to_string();

    let r = reqwest::get(format!("http://{addr}/storage/{id}?w=50")).await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.bytes().await?, &payload[..]);
    Ok(())
}

#[tokio::test]
async fn authed_serve_also_transforms() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let token = mint_token(addr, &db).await;
    let id = upload_png(&addr, &db, &token, 200, 100).await;

    let r = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/{id}?w=50&format=jpeg"
        ))
        .bearer_auth(&token)
        .send()
        .await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers().get("content-type").unwrap(), "image/jpeg");
    Ok(())
}

/// RT-027: `RTDB_IMAGE_MAX_PIXELS` (25 MP in the test config) is a pixel cap,
/// but only the decode budget of four bytes per pixel bounded a source, so a
/// 36 MP grayscale PNG fit the 100 MB budget and decoded. It is refused by
/// pixel count now; a grayscale source just under the cap still transforms.
#[tokio::test]
async fn source_over_max_pixels_is_refused_whatever_its_color_type() -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let token = mint_token(addr, &db).await;

    let over = upload_gray_png(&addr, &db, &token, 6_000, 6_000).await;
    let r = reqwest::get(format!("http://{addr}/storage/{over}?w=31")).await?;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = r.json().await?;
    assert_eq!(body["code"], "BAD_REQUEST");
    assert_eq!(body["message"], "image exceeds max pixels for transform");

    // 4,999 x 5,000 = 24,995,000 pixels, under the cap.
    let under = upload_gray_png(&addr, &db, &token, 4_999, 5_000).await;
    let r = reqwest::get(format!("http://{addr}/storage/{under}?w=31")).await?;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers().get("content-type").unwrap(), "image/png");
    let out = r.bytes().await?;
    assert_eq!(image::load_from_memory(&out)?.dimensions(), (31, 31));
    Ok(())
}

/// A blob of more than two storage chunks that starts with `prefix`.
fn chunked_blob(prefix: &[u8]) -> Vec<u8> {
    let mut body = prefix.to_vec();
    body.extend((0..2 * 1024 * 1024 + 7).map(|i| (i % 251) as u8));
    body
}

/// Serves a chunked blob with `query` and `range` and checks it answers like
/// the plain serve: the original bytes, streamed (no `Content-Length`).
async fn assert_streamed_original(
    content_type: &str,
    prefix: &[u8],
    served_type: &str,
    disposition: &str,
    query: &str,
    range: Option<&str>,
) -> anyhow::Result<()> {
    let state = test_state().await;
    let addr = spawn_app(state.clone()).await;
    let db = bare_db(&state).await;
    let token = mint_token(addr, &db).await;
    let body = chunked_blob(prefix);
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{}", &*db))
        .bearer_auth(&token)
        .header("content-type", content_type)
        .body(body.clone())
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    let id = resp.json::<serde_json::Value>().await?["id"]
        .as_str()
        .expect("id")
        .to_string();

    let mut request = reqwest::Client::new().get(format!("http://{addr}/storage/{id}{query}"));
    if let Some(range) = range {
        request = request.header("range", range);
    }
    let r = request.send().await?;
    assert_eq!(r.status(), StatusCode::OK);
    let header = |name: &str| {
        r.headers()
            .get(name)
            .map(|v| v.to_str().unwrap().to_string())
    };
    assert_eq!(header("content-type").as_deref(), Some(served_type));
    assert_eq!(header("content-disposition").as_deref(), Some(disposition));
    assert_eq!(header("x-content-type-options").as_deref(), Some("nosniff"));
    assert_eq!(
        header("cache-control").as_deref(),
        Some("public, max-age=31536000, immutable")
    );
    // Range is ignored on a transform request, and only a plain fetch offers it.
    assert_eq!(
        header("accept-ranges").as_deref(),
        query.is_empty().then_some("bytes")
    );
    assert_eq!(header("content-length"), None, "served from one buffer");
    let served = r.bytes().await?;
    assert!(served.as_ref() == body.as_slice(), "bytes differ");
    Ok(())
}

#[tokio::test]
async fn transform_params_on_a_chunked_non_image_stream_it() -> anyhow::Result<()> {
    assert_streamed_original(
        "text/html",
        b"not an image\n",
        "application/octet-stream",
        "attachment",
        "?w=1",
        Some("bytes=0-1"),
    )
    .await
}

#[tokio::test]
async fn transform_params_on_a_chunked_non_image_typed_as_one_stream_it() -> anyhow::Result<()> {
    assert_streamed_original(
        "image/png",
        b"not an image\n",
        "image/png",
        "inline",
        "?w=1",
        None,
    )
    .await
}

#[tokio::test]
async fn transform_params_on_a_chunked_corrupt_png_stream_it() -> anyhow::Result<()> {
    assert_streamed_original(
        "image/png",
        b"\x89PNG\r\n\x1a\nbroken",
        "image/png",
        "inline",
        "?w=1",
        None,
    )
    .await
}

#[tokio::test]
async fn an_ignored_range_on_a_chunked_blob_streams_it() -> anyhow::Result<()> {
    assert_streamed_original(
        "application/pdf",
        b"%PDF-1.7\n",
        "application/pdf",
        "inline",
        "",
        Some("bytes=0-1,5-6"),
    )
    .await
}
