//! Regression tests from adversarial round 3 (build 72b17a36): the router group.
//! One module of the single server integration-test binary (see main.rs).

use reqwest::header::{ALLOW, CACHE_CONTROL, CONTENT_TYPE};
use reqwest::{Client, Method, StatusCode};
use serde_json::Value;

/// A throwaway SPA directory with an index, a hashed asset and the version
/// manifest, served by a fresh app. Returns the address and the directory to
/// remove afterwards.
async fn spa_app() -> anyhow::Result<(std::net::SocketAddr, std::path::PathBuf)> {
    let dir = std::env::temp_dir().join(format!("rtdb-static-{}", uuid::Uuid::now_v7().simple()));
    std::fs::create_dir_all(dir.join("assets"))?;
    std::fs::write(
        dir.join("index.html"),
        "<html><body>dashboard</body></html>",
    )?;
    std::fs::write(dir.join("assets").join("app.js"), "console.log(1)")?;
    std::fs::write(dir.join("version.json"), r#"{"version":"1"}"#)?;
    std::fs::write(dir.join("robots.txt"), "User-agent: *")?;

    let mut cfg = crate::common::test_config();
    cfg.static_dir = Some(dir.to_string_lossy().to_string());
    let pool = crate::common::test_pool(&cfg.database_url).await?;
    rtdb_server::db::bootstrap(&pool).await?;
    let state = rtdb_server::AppState::new(pool, cfg, crate::common::test_hot());
    Ok((crate::common::spawn_app(state).await, dir))
}

fn cache_control(resp: &reqwest::Response) -> String {
    resp.headers()
        .get(CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

// RT-053: a mis-cased or percent-encoded spelling of an API path is an unknown
// route like any other, never the 200 SPA shell. The raw bytes go on the wire,
// so the client must not normalize them first.
#[tokio::test]
async fn api_path_spellings_answer_json_404_not_spa_html() -> anyhow::Result<()> {
    let (addr, dir) = spa_app().await?;
    let client = Client::new();
    for path in [
        "/API/query",
        "/Api/nonexistent",
        "/api%2fquery",
        "/admin%2fdbs",
        "/%61pi/query",
        "/%41DMIN/dbs",
        "/Auth/github/begin",
        "/SHARE/x",
        "/Storage/some-blob",
        "//api/query",
    ] {
        let resp = client.get(format!("http://{addr}{path}")).send().await?;
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let body = resp.text().await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}: {body}");
        assert!(
            content_type.starts_with("application/json"),
            "{path}: {content_type}"
        );
        let json: Value = serde_json::from_str(&body)?;
        assert_eq!(json["code"], "NOT_FOUND", "{path}");
    }

    // The dashboard's own client routes keep deep-linking to the SPA.
    for path in ["/", "/dbs/some-db/tables", "/storage", "/Console", "/APIX"] {
        let resp = client.get(format!("http://{addr}{path}")).send().await?;
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert!(resp.text().await?.contains("dashboard"), "{path}");
    }
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}

// RT-054: a non-GET method on a static or SPA path is the JSON
// METHOD_NOT_ALLOWED envelope, not an empty 405, and no error response carries
// the one-year immutable cache header.
#[tokio::test]
async fn non_get_on_static_paths_is_json_405_without_immutable_cache() -> anyhow::Result<()> {
    let (addr, dir) = spa_app().await?;
    let client = Client::new();
    for method in [Method::POST, Method::PUT, Method::PATCH, Method::DELETE] {
        for path in [
            "/",
            "/foo",
            "/robots.txt",
            "/assets/app.js",
            "/version.json",
        ] {
            let resp = client
                .request(method.clone(), format!("http://{addr}{path}"))
                .send()
                .await?;
            let status = resp.status();
            let cc = cache_control(&resp);
            let allow = resp
                .headers()
                .get(ALLOW)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let content_type = resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let body = resp.text().await?;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {path}");
            assert!(
                content_type.starts_with("application/json"),
                "{method} {path}: {content_type}"
            );
            let json: Value = serde_json::from_str(&body)?;
            assert_eq!(json["code"], "METHOD_NOT_ALLOWED", "{method} {path}");
            assert!(!cc.contains("immutable"), "{method} {path}: {cc}");
            assert!(allow.contains("GET"), "{method} {path}: allow={allow:?}");
        }
    }

    // A mis-cased API path with a write method is the unknown-route envelope.
    let resp = client
        .post(format!("http://{addr}/API/query"))
        .send()
        .await?;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert!(!cache_control(&resp).contains("immutable"));
    let json: Value = resp.json().await?;
    assert_eq!(json["code"], "NOT_FOUND");
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}

// RT-054: the version manifest is how a stale tab learns about a deploy, so it
// is revalidated on every load while hashed assets stay immutable.
#[tokio::test]
async fn version_json_is_revalidated_while_assets_stay_immutable() -> anyhow::Result<()> {
    let (addr, dir) = spa_app().await?;

    let resp = reqwest::get(format!("http://{addr}/version.json")).await?;
    assert_eq!(resp.status(), StatusCode::OK);
    let cc = cache_control(&resp);
    assert!(!cc.contains("immutable"), "{cc}");
    assert!(cc.contains("no-cache"), "{cc}");

    let resp = reqwest::get(format!("http://{addr}/assets/app.js")).await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(cache_control(&resp), "public, max-age=31536000, immutable");

    let resp = reqwest::get(format!("http://{addr}/robots.txt")).await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(cache_control(&resp), "public, max-age=31536000, immutable");
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
