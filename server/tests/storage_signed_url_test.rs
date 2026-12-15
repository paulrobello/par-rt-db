//! Integration tests for signed, time-limited storage URLs.
//!
//! Covers the mint endpoint (`GET /api/storage/{db}/{id}/signed-url`) and the
//! additive signature verification on the public serve route
//! (`GET /storage/{id}?exp=&sig=`). The mint endpoint's returned `url` embeds
//! `config.public_url` (`http://localhost:0` in tests), so tests extract the
//! `/storage/...?...` path+query and re-fetch against the ephemeral test addr.

use crate::common::{
    admin_get, admin_post, fresh_db, spawn_app, test_state, test_state_with_require_signed_urls,
    test_state_with_signed_only_dbs, test_state_with_transforms_disabled,
};
use rtdb_server::signed_url;
use rtdb_server::storage;
use serde_json::json;
use std::net::SocketAddr;

/// Mint a machine token authorized for `db` (mirrors `storage_test`'s helper).
async fn mint_token(addr: SocketAddr, db: &str) -> String {
    let resp = admin_post(
        addr,
        "/admin/mint-token",
        json!({ "db": db, "name": "test-token" }),
    )
    .await;
    let body: serde_json::Value = resp.json().await.expect("parse mint-token response");
    body["token"].as_str().expect("token present").to_string()
}

/// Seed a blob directly and return its id + the bytes written.
async fn seed(state: &std::sync::Arc<rtdb_server::AppState>, db: &str) -> (String, Vec<u8>) {
    let bytes = b"signed-url payload".to_vec();
    let sha = storage::sha256_hex_bytes(&bytes);
    let id = storage::put(
        &state.pool,
        db,
        &sha,
        bytes.len() as i64,
        Some("text/plain"),
        None,
        &bytes,
    )
    .await
    .expect("seed blob");
    (id, bytes)
}

#[tokio::test]
async fn mint_then_serve_returns_bytes() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, bytes) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;

    // Mint via the endpoint.
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}/signed-url"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await?;
    let url = body["url"].as_str().expect("url present");
    let exp = body["expiresAt"].as_i64().expect("expiresAt present");
    assert!(exp > rtdb_server::db::now_ms());

    // The returned URL embeds the test public_url host; swap to the live addr.
    let path = &url[url.find("/storage/").expect("path present")..];
    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);
    Ok(())
}

#[tokio::test]
async fn signature_is_bound_to_the_transform_it_was_minted_for() -> anyhow::Result<()> {
    // SEC-003: the signature covers the canonical transform params, so one
    // signature authorizes exactly one render. A URL minted for `w=100` must
    // not serve `w=200`, nor the un-transformed blob, and a plain signature
    // must not authorize a transform.
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;

    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/{id}/signed-url?w=100"
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await?;
    let url = body["url"].as_str().expect("url present").to_string();
    assert!(
        url.contains("w=100"),
        "the mint must echo the render it signed: {url}"
    );
    let path = url[url.find("/storage/").expect("path present")..].to_string();
    let exp = body["expiresAt"].as_i64().expect("expiresAt present");
    let sig = url.rsplit("sig=").next().expect("sig in url").to_string();

    // Widening the render invalidates the signature.
    let widened = path.replace("w=100", "w=200");
    let resp = reqwest::get(format!("http://{addr}{widened}")).await?;
    assert_eq!(
        resp.status(),
        403,
        "a signature minted for w=100 must not serve w=200"
    );

    // Dropping the transform (full-resolution fetch) invalidates it too.
    let resp = reqwest::get(format!("http://{addr}/storage/{id}?exp={exp}&sig={sig}")).await?;
    assert_eq!(
        resp.status(),
        403,
        "a signature minted for a thumbnail must not serve the original"
    );

    // And the reverse: a plain signature must not authorize a transform.
    let plain_sig = signed_url::sign(&state.limits.signed_url_key, &id, exp, "");
    let resp = reqwest::get(format!(
        "http://{addr}/storage/{id}?w=100&exp={exp}&sig={plain_sig}"
    ))
    .await?;
    assert_eq!(
        resp.status(),
        403,
        "an un-transformed signature must not authorize a render"
    );
    Ok(())
}

// A signature minted for a render must not survive the transform kill switch.
// `TransformParams::canonical()` is derived from `parse()` alone, which does
// not consult `RTDB_IMAGE_TRANSFORMS_ENABLED`; without an explicit check the
// signature for `w=100` still verifies while `serve_bytes` skips the transform
// and hands back the ORIGINAL full-resolution bytes — the thumbnail capability
// silently widens to the whole blob.
#[tokio::test]
async fn transform_signature_rejected_when_transforms_disabled() -> anyhow::Result<()> {
    let state = test_state_with_transforms_disabled().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, bytes) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;

    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/{id}/signed-url?w=100"
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    let url = resp.json::<serde_json::Value>().await?["url"]
        .as_str()
        .expect("url present")
        .to_string();
    let path = &url[url.find("/storage/").expect("path present")..];

    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(
        served.status(),
        403,
        "a w=100 signature must not serve the full-resolution original once \
         transforms are killswitched off"
    );
    assert_ne!(
        served.bytes().await?.as_ref(),
        &bytes[..],
        "the original bytes must not leak through the rejected render"
    );

    // A plain (un-transformed) signed URL is unaffected by the kill switch.
    let plain = reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}/signed-url"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(plain.status(), 200);
    let plain_url = plain.json::<serde_json::Value>().await?["url"]
        .as_str()
        .expect("url present")
        .to_string();
    let plain_path = &plain_url[plain_url.find("/storage/").expect("path present")..];
    let served = reqwest::get(format!("http://{addr}{plain_path}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);
    Ok(())
}

#[tokio::test]
async fn expired_signature_returns_403() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;

    let past = rtdb_server::db::now_ms() - 1000;
    let sig = signed_url::sign(&state.limits.signed_url_key, &id, past, "");
    let resp = reqwest::get(format!("http://{addr}/storage/{id}?exp={past}&sig={sig}")).await?;
    assert_eq!(resp.status(), 403);
    Ok(())
}

#[tokio::test]
async fn tampered_signature_returns_403() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;

    let exp = rtdb_server::db::now_ms() + 60_000;
    let sig = signed_url::sign(&state.limits.signed_url_key, &id, exp, "");
    let mut chars: Vec<char> = sig.chars().collect();
    let last_idx = chars.len() - 1;
    let last = chars[last_idx];
    chars[last_idx] = if last == '0' { '1' } else { '0' };
    let bad: String = chars.into_iter().collect();

    let resp = reqwest::get(format!("http://{addr}/storage/{id}?exp={exp}&sig={bad}")).await?;
    assert_eq!(resp.status(), 403);
    Ok(())
}

#[tokio::test]
async fn tampered_id_returns_403() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;

    let exp = rtdb_server::db::now_ms() + 60_000;
    let sig = signed_url::sign(&state.limits.signed_url_key, &id, exp, "");
    // Valid sig for `id`, fetched against a different id in the path.
    let resp = reqwest::get(format!(
        "http://{addr}/storage/other-id?exp={exp}&sig={sig}"
    ))
    .await?;
    assert_eq!(resp.status(), 403);
    Ok(())
}

#[tokio::test]
async fn tampered_exp_returns_403() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;

    let exp = rtdb_server::db::now_ms() + 60_000;
    let sig = signed_url::sign(&state.limits.signed_url_key, &id, exp, "");
    // The sig was computed over `exp`; fetching with a different exp fails verify.
    let tampered_exp = exp + 1;
    let resp = reqwest::get(format!(
        "http://{addr}/storage/{id}?exp={tampered_exp}&sig={sig}"
    ))
    .await?;
    assert_eq!(resp.status(), 403);
    Ok(())
}

#[tokio::test]
async fn partial_signature_returns_403() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;

    let exp = rtdb_server::db::now_ms() + 60_000;
    let sig = signed_url::sign(&state.limits.signed_url_key, &id, exp, "");

    // exp without sig
    let r1 = reqwest::get(format!("http://{addr}/storage/{id}?exp={exp}")).await?;
    assert_eq!(r1.status(), 403);
    // sig without exp
    let r2 = reqwest::get(format!("http://{addr}/storage/{id}?sig={sig}")).await?;
    assert_eq!(r2.status(), 403);
    Ok(())
}

#[tokio::test]
async fn no_signature_remains_public() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, bytes) = seed(&state, &db).await;

    let served = reqwest::get(format!("http://{addr}/storage/{id}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);
    Ok(())
}

/// Mint a signed URL for `id` with `ttl_seconds` and return its
/// `/storage/...?...` path + query, to fetch against the live test addr.
async fn mint_path(addr: SocketAddr, db: &str, id: &str, bearer: &str, ttl_seconds: u64) -> String {
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}/signed-url"))
        .header("Authorization", format!("Bearer {bearer}"))
        .query(&[("ttlSeconds", ttl_seconds.to_string())])
        .send()
        .await
        .expect("mint signed url");
    let url = resp.json::<serde_json::Value>().await.expect("mint json")["url"]
        .as_str()
        .expect("url present")
        .to_string();
    url[url.find("/storage/").expect("path present")..].to_string()
}

fn cache_control(resp: &reqwest::Response) -> String {
    resp.headers()
        .get("cache-control")
        .and_then(|value| value.to_str().ok())
        .expect("cache-control header")
        .to_string()
}

fn max_age(cache_control: &str) -> u64 {
    cache_control
        .split(", ")
        .find_map(|directive| directive.strip_prefix("max-age="))
        .expect("max-age directive")
        .parse()
        .expect("numeric max-age")
}

/// Signed URL of `image_id` minted with a transform, as path + query.
async fn mint_render_path(addr: SocketAddr, db: &str, image_id: &str, bearer: &str) -> String {
    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/{image_id}/signed-url"
        ))
        .header("Authorization", format!("Bearer {bearer}"))
        .query(&[("w", "16"), ("ttlSeconds", "60")])
        .send()
        .await
        .expect("mint signed render url");
    let url = resp.json::<serde_json::Value>().await.expect("mint json")["url"]
        .as_str()
        .expect("url present")
        .to_string();
    url[url.find("/storage/").expect("path present")..].to_string()
}

/// RT-029: every serve used the one-year `immutable` header, so a signed URL
/// stayed fresh in a CDN or browser long after its signature expired. A signed
/// response is now public only for the time left on the signature — on the
/// plain serve, a `Range` reply and a transformed render alike — while the
/// unsigned opaque URL of the same blob keeps the one-year header.
#[tokio::test]
async fn signed_serve_cache_lifetime_is_bounded_by_the_signature() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, bytes) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;

    let public = reqwest::get(format!("http://{addr}/storage/{id}")).await?;
    assert_eq!(public.status(), 200);
    assert_eq!(
        cache_control(&public),
        "public, max-age=31536000, immutable"
    );

    let path = mint_path(addr, &db, &id, &token, 60).await;

    let plain = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(plain.status(), 200);
    let cc = cache_control(&plain);
    assert_eq!(plain.bytes().await?.as_ref(), &bytes[..]);
    assert!(cc.starts_with("public, max-age="), "{cc}");
    assert!((1..=60).contains(&max_age(&cc)), "{cc}");
    assert!(!cc.contains("immutable"), "{cc}");

    let partial = reqwest::Client::new()
        .get(format!("http://{addr}{path}"))
        .header("Range", "bytes=0-3")
        .send()
        .await?;
    assert_eq!(partial.status(), 206);
    assert!(max_age(&cache_control(&partial)) <= 60);

    // A signed render is a public URL too, bounded the same way.
    let img = image::RgbImage::from_fn(32, 32, |x, _| image::Rgb([(x * 8) as u8, 64, 128]));
    let mut png = Vec::new();
    image::DynamicImage::ImageRgb8(img)
        .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
        .expect("encode png");
    let upload = reqwest::Client::new()
        .post(format!("http://{addr}/api/storage/{db}"))
        .bearer_auth(&token)
        .header("content-type", "image/png")
        .body(png)
        .send()
        .await?;
    let image_id = upload.json::<serde_json::Value>().await?["id"]
        .as_str()
        .expect("uploaded id")
        .to_string();
    let render_path = mint_render_path(addr, &db, &image_id, &token).await;
    let rendered = reqwest::get(format!("http://{addr}{render_path}")).await?;
    assert_eq!(rendered.status(), 200);
    assert_eq!(rendered.headers().get("content-type").unwrap(), "image/png");
    let cc = cache_control(&rendered);
    assert!(cc.starts_with("public, max-age="), "{cc}");
    assert!(max_age(&cc) <= 60, "{cc}");
    Ok(())
}

/// RT-029: an `Authorization`-bearing response marked `public` may be stored
/// by a shared cache and replayed without the token (RFC 9111 §3.5). The
/// authed serve is now `private`, on the plain serve and the `Range` reply.
#[tokio::test]
async fn authed_serve_cache_control_is_private() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, bytes) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;

    let plain = reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}"))
        .bearer_auth(&token)
        .send()
        .await?;
    assert_eq!(plain.status(), 200);
    let cc = cache_control(&plain);
    assert_eq!(plain.bytes().await?.as_ref(), &bytes[..]);
    assert!(cc.starts_with("private, max-age="), "{cc}");
    assert!(!cc.contains("public"), "{cc}");
    assert!(!cc.contains("immutable"), "{cc}");

    let partial = reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}"))
        .bearer_auth(&token)
        .header("Range", "bytes=0-3")
        .send()
        .await?;
    assert_eq!(partial.status(), 206);
    assert!(cache_control(&partial).starts_with("private, "));
    Ok(())
}

#[tokio::test]
async fn ttl_is_clamped() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;
    let now = rtdb_server::db::now_ms();

    // Over the cap clamps to MAX (7d); ttl=0 clamps to the 1s minimum.
    let over = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/{id}/signed-url?ttlSeconds=999999999"
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    let exp_over = over.json::<serde_json::Value>().await?["expiresAt"]
        .as_i64()
        .unwrap();
    // `now` was captured before the HTTP round-trip, while the server computes
    // `exp_over` after it, so allow a few seconds of slack. The clamp is still
    // proven: unclamped, a 999999999s ttl would land ~31 years out, not 7d+5s.
    assert!(exp_over <= now + (signed_url::MAX_SIGNED_URL_TTL_SECS as i64 + 5) * 1000);

    let zero = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/{id}/signed-url?ttlSeconds=0"
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    let exp_zero = zero.json::<serde_json::Value>().await?["expiresAt"]
        .as_i64()
        .unwrap();
    assert!(exp_zero >= now + 1000); // at least the 1s floor
    Ok(())
}

#[tokio::test]
async fn negative_ttl_clamps_to_minimum() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;
    let now = rtdb_server::db::now_ms();

    // A negative ttl clamps to the 1s floor (not the 1h default a naive
    // u64 parse would fall back to). Allow ~2s of HTTP round-trip slack.
    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/{id}/signed-url?ttlSeconds=-5"
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 200);
    let exp = resp.json::<serde_json::Value>().await?["expiresAt"]
        .as_i64()
        .unwrap();
    assert!(exp <= now + 3000); // clamped to ~1s, well under the 3600s default
    assert!(exp >= now + 1000); // at least the 1s floor
    Ok(())
}

#[tokio::test]
async fn mint_requires_db_authorization() -> anyhow::Result<()> {
    let state = test_state().await;
    let db_a = fresh_db(&state).await;
    let db_b = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id_a, _) = seed(&state, &db_a).await;
    let token_b = mint_token(addr, &db_b).await; // authorized for db_b, not db_a

    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db_a}/{id_a}/signed-url"
        ))
        .header("Authorization", format!("Bearer {token_b}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 403);

    // No bearer at all → 401.
    let noauth = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db_a}/{id_a}/signed-url"
        ))
        .send()
        .await?;
    assert_eq!(noauth.status(), 401);
    Ok(())
}

// --- SEC-113: require-signature mode + db-scope the mint ---

// SEC-113: when `RTDB_STORAGE_REQUIRE_SIGNED_URLS=true`, the public serve
// route rejects an opaque-id-only fetch (no `?exp=&sig=`) with 403. A valid
// signed URL still serves.
#[tokio::test]
async fn sec113_require_signed_mode_rejects_opaque_id_only() -> anyhow::Result<()> {
    let state = test_state_with_require_signed_urls().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, bytes) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;

    // Opaque id alone is rejected — the prior behavior (anyone with the id
    // fetches the bytes) is disabled in this mode.
    let no_sig = reqwest::get(format!("http://{addr}/storage/{id}")).await?;
    assert_eq!(no_sig.status(), 403);

    // A valid signed URL still serves.
    let mint = reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}/signed-url"))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(mint.status(), 200);
    let url = mint.json::<serde_json::Value>().await?["url"]
        .as_str()
        .expect("url")
        .to_string();
    let path = &url[url.find("/storage/").expect("path")..];
    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);
    Ok(())
}

// SEC-113: a partial signature (only `exp`, no `sig`) is rejected even in
// require-signed mode — both must be present.
#[tokio::test]
async fn sec113_require_signed_mode_rejects_partial_signature() -> anyhow::Result<()> {
    let state = test_state_with_require_signed_urls().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;

    let exp = rtdb_server::db::now_ms() + 60_000;
    let exp_only = reqwest::get(format!("http://{addr}/storage/{id}?exp={exp}")).await?;
    assert_eq!(exp_only.status(), 403);
    Ok(())
}

// SEC-113: in default (require-signed=false) mode, the opaque id alone still
// serves — guards against an accidental default flip that would break every
// existing public bearer URL.
#[tokio::test]
async fn sec113_default_mode_still_allows_opaque_id() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, bytes) = seed(&state, &db).await;

    let served = reqwest::get(format!("http://{addr}/storage/{id}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);
    Ok(())
}

// Per-database scope: a listed database is signed-only while a sibling
// database on the same server keeps serving by opaque id. Listed-db signed
// fetches still work.
#[tokio::test]
async fn sec113_per_db_scope_signs_only_listed_db() -> anyhow::Result<()> {
    // Database names are generated per test, so the scope is set after creation.
    let probe = test_state().await;
    let signed_db = fresh_db(&probe).await;
    let public_db = fresh_db(&probe).await;
    let state = test_state_with_signed_only_dbs(&[&signed_db]).await;
    let addr = spawn_app(state.clone()).await;
    let (signed_id, bytes) = seed(&state, &signed_db).await;
    let (public_id, _) = seed(&state, &public_db).await;

    let denied = reqwest::get(format!("http://{addr}/storage/{signed_id}")).await?;
    assert_eq!(denied.status(), 403);
    let open = reqwest::get(format!("http://{addr}/storage/{public_id}")).await?;
    assert_eq!(open.status(), 200);

    let token = mint_token(addr, &signed_db).await;
    let mint = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{signed_db}/{signed_id}/signed-url"
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(mint.status(), 200);
    let url = mint.json::<serde_json::Value>().await?["url"]
        .as_str()
        .expect("url")
        .to_string();
    let path = &url[url.find("/storage/").expect("path")..];
    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);
    Ok(())
}

// The scope is read back (read-only) from GET /admin/config.
#[tokio::test]
async fn sec113_scope_is_read_back_via_admin_config() -> anyhow::Result<()> {
    for (state, mode, dbs) in [
        (test_state().await, "off", vec![]),
        (test_state_with_require_signed_urls().await, "all", vec![]),
        (
            test_state_with_signed_only_dbs(&["alpha", "beta"]).await,
            "databases",
            vec!["alpha", "beta"],
        ),
    ] {
        let addr = spawn_app(state).await;
        let body: serde_json::Value = admin_get(addr, "/admin/config").await.json().await?;
        assert_eq!(body["storageSignedUrls"]["mode"], mode);
        assert_eq!(body["storageSignedUrls"]["databases"], json!(dbs));
    }
    Ok(())
}

// SEC-113: the mint endpoint must reject a caller authorized for db A asking
// to sign an id that lives in db B. Cross-db mismatch returns 404 (matching
// the authed-serve behavior for a foreign id — existence of an id in another
// db is not disclosed).
#[tokio::test]
async fn sec113_mint_rejects_cross_db_id() -> anyhow::Result<()> {
    let state = test_state().await;
    let db_a = fresh_db(&state).await;
    let db_b = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id_a, _) = seed(&state, &db_a).await;
    let token_b = mint_token(addr, &db_b).await;

    // token_b is authorized for db_b but id_a lives in db_a — the mint must
    // refuse, since minting grants a capability against the public serve route.
    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db_b}/{id_a}/signed-url"
        ))
        .header("Authorization", format!("Bearer {token_b}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 404);

    // Minting the same id against its real owner db_a still works.
    let token_a = mint_token(addr, &db_a).await;
    let ok = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db_a}/{id_a}/signed-url"
        ))
        .header("Authorization", format!("Bearer {token_a}"))
        .send()
        .await?;
    assert_eq!(ok.status(), 200);
    Ok(())
}

// SEC-113: minting an id that does not exist anywhere returns 404 (the
// storage_index lookup misses), not 403 — keeps the not-found vs forbidden
// distinction consistent with the authed serve route.
#[tokio::test]
async fn sec113_mint_unknown_id_returns_404() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let token = mint_token(addr, &db).await;

    let resp = reqwest::Client::new()
        .get(format!(
            "http://{addr}/api/storage/{db}/never-existed/signed-url"
        ))
        .header("Authorization", format!("Bearer {token}"))
        .send()
        .await?;
    assert_eq!(resp.status(), 404);
    Ok(())
}

/// The admin key may mint directly — the RtDbAdminClient.getSignedUrl contract
/// (card 01a18ac4904): a bearer of the admin key gets `{url, expiresAt}` and
/// the returned URL serves the blob. The db-scoped token path is unchanged.
#[tokio::test]
async fn admin_key_can_mint_signed_url() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, bytes) = seed(&state, &db).await;

    // Mint with the admin key (no db-scoped token at all).
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}/signed-url"))
        .header("Authorization", "Bearer test-admin-key")
        .send()
        .await?;
    assert_eq!(resp.status(), 200, "mint body: {}", resp.text().await?);
    let body: serde_json::Value = resp.json().await?;
    let url = body["url"].as_str().expect("url present");
    let exp = body["expiresAt"].as_i64().expect("expiresAt present");
    assert!(exp > rtdb_server::db::now_ms());

    // The URL serves the bytes (swap the public_url host for the live addr).
    let path = &url[url.find("/storage/").expect("path present")..];
    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);
    Ok(())
}

// --- SEC-303: the signed-URL mint enforces the blob owner ---

/// An allowlisted user session for `db`, returning `(bearer, user_id)`.
async fn allowlisted_user(addr: SocketAddr, pool: &sqlx::PgPool, db: &str) -> (String, String) {
    let suffix = uuid::Uuid::now_v7().simple();
    let user_id = format!("u-s303-{suffix}");
    let email = format!("s303-{suffix}@example.com");
    let bearer = crate::common::mint_user_session(pool, &user_id, &email).await;
    let resp = admin_post(
        addr,
        "/admin/allowlist",
        json!({"db": db, "action": "add", "email": email}),
    )
    .await;
    assert_eq!(resp.status(), 200);
    (bearer, user_id)
}

async fn mint_as(addr: SocketAddr, db: &str, id: &str, bearer: &str) -> reqwest::Response {
    reqwest::Client::new()
        .get(format!("http://{addr}/api/storage/{db}/{id}/signed-url"))
        .header("Authorization", format!("Bearer {bearer}"))
        .send()
        .await
        .expect("mint request")
}

#[tokio::test]
async fn sec303_non_owner_cannot_mint_signed_url_for_a_users_blob() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (bearer_a, user_a) = allowlisted_user(addr, &state.pool, db.as_str()).await;
    let (bearer_b, _) = allowlisted_user(addr, &state.pool, db.as_str()).await;

    let bytes = b"owned by user a".to_vec();
    let id = storage::put(
        &state.pool,
        db.as_str(),
        &storage::sha256_hex_bytes(&bytes),
        bytes.len() as i64,
        Some("text/plain"),
        Some(&user_a),
        &bytes,
    )
    .await?;

    // B is authorized for the db but is not the blob owner: 403, no URL.
    let resp = mint_as(addr, db.as_str(), &id, &bearer_b).await;
    assert_eq!(resp.status(), 403);
    let body = resp.text().await?;
    assert!(!body.contains("sig="), "no signed URL on denial: {body}");

    // The owner still mints, and the URL serves the bytes.
    let resp = mint_as(addr, db.as_str(), &id, &bearer_a).await;
    assert_eq!(resp.status(), 200);
    let minted: serde_json::Value = resp.json().await?;
    let url = minted["url"].as_str().expect("url");
    let path = &url[url.find("/storage/").expect("path")..];
    let served = reqwest::get(format!("http://{addr}{path}")).await?;
    assert_eq!(served.status(), 200);
    assert_eq!(served.bytes().await?.as_ref(), &bytes[..]);

    // The admin key still mints for any blob.
    let resp = mint_as(addr, db.as_str(), &id, "test-admin-key").await;
    assert_eq!(resp.status(), 200);
    Ok(())
}

#[tokio::test]
async fn sec303_machine_owned_and_unowned_blobs_stay_mintable_db_wide() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (bearer, _) = allowlisted_user(addr, &state.pool, db.as_str()).await;

    // `machine:`-prefixed and unowned blobs are db-open, per
    // `enforce_blob_owner`'s documented read semantics.
    for (tag, owner) in [
        (&b"machine"[..], Some("machine:tok")),
        (&b"unowned"[..], None),
    ] {
        let bytes = [b"db-open ", tag].concat();
        let id = storage::put(
            &state.pool,
            db.as_str(),
            &storage::sha256_hex_bytes(&bytes),
            bytes.len() as i64,
            Some("text/plain"),
            owner,
            &bytes,
        )
        .await?;
        let resp = mint_as(addr, db.as_str(), &id, &bearer).await;
        assert_eq!(resp.status(), 200, "owner {owner:?} must stay mintable");
    }
    Ok(())
}

// IMP-013: an unparsable `ttlSeconds` used to be silently replaced by the 1h
// default, minting an hour-long URL the caller never asked for. It is now a
// 400; absent or empty still selects the default, and integers keep the clamp.
#[tokio::test]
async fn unparsable_ttl_is_a_400_not_a_silent_default() -> anyhow::Result<()> {
    let state = test_state().await;
    let db = fresh_db(&state).await;
    let addr = spawn_app(state.clone()).await;
    let (id, _) = seed(&state, &db).await;
    let token = mint_token(addr, &db).await;
    let now = rtdb_server::db::now_ms();
    let mint = |query: &str| {
        let token = token.clone();
        let url = format!("http://{addr}/api/storage/{db}/{id}/signed-url{query}");
        async move {
            reqwest::Client::new()
                .get(url)
                .header("Authorization", format!("Bearer {token}"))
                .send()
                .await
        }
    };

    for value in ["abc", "1.5", "60s"] {
        let resp = mint(&format!("?ttlSeconds={value}")).await?;
        assert_eq!(resp.status(), 400, "ttlSeconds={value}");
        let body: serde_json::Value = resp.json().await?;
        assert_eq!(body["code"], "BAD_REQUEST", "ttlSeconds={value}");
        assert_eq!(
            body["message"], "ttlSeconds must be a whole number of seconds",
            "ttlSeconds={value}"
        );
    }

    for query in ["", "?ttlSeconds="] {
        let resp = mint(query).await?;
        assert_eq!(resp.status(), 200, "query {query:?}");
        let exp = resp.json::<serde_json::Value>().await?["expiresAt"]
            .as_i64()
            .unwrap();
        // ~1h out: the default, not a 1s clamp and not a rejection.
        assert!(exp >= now + 3600 * 1000, "query {query:?}");
        assert!(exp <= now + (3600 + 5) * 1000, "query {query:?}");
    }

    Ok(())
}
