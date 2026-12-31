// Round-5 adversarial fix-train regression tests (storage area).
// RT-250 and RT-253 exercise private functions and are pinned inline in
// src/backup.rs and src/subs/mod.rs.

use std::io::Cursor;

use futures_util::stream::StreamExt;
use image::GenericImageView;
use rtdb_server::auth::PrincipalCtx;
use rtdb_server::db;
use rtdb_server::image_transform::{
    Fit, OutFormat, TransformConfig, TransformError, TransformParams, apply,
};
use rtdb_server::schema::SchemaDef;
use rtdb_server::snapshot::{self, ImportQuotas};
use rtdb_server::txn::test_support::execute_txn;
use rtdb_server::txn::{Step, Transaction};

use crate::common::{TestDb, test_state, wrap_test_db};

fn transform(bytes: &[u8], w: Option<u32>) -> Result<Vec<u8>, TransformError> {
    let cfg = TransformConfig {
        enabled: true,
        max_dim: 2048,
        max_pixels: 25_000_000,
        default_quality: 80,
    };
    let params = TransformParams {
        w,
        h: None,
        fit: Fit::Contain,
        q: Some(90),
        format: OutFormat::Auto,
    };
    apply(bytes, None, &params, &cfg).map(|(out, _)| out)
}

#[test]
fn rt_251_gif_without_a_frame_is_not_an_image() {
    let gif: &[u8] = b"GIF89a\x04\x00\x04\x00\x81\x00\x00\xff\x00\x00\x00\xff\x00\x00\x00\xff\x00\x00\x00\x21\xff\x0bNETSCAPE2.0\x03\x01\x00\x00\x00;";
    assert!(matches!(
        transform(gif, Some(8)),
        Err(TransformError::NotImage)
    ));
}

/// A JPEG carrying an APP1 Exif segment with only the orientation tag.
fn oriented_jpeg(w: u32, h: u32, orientation: u8) -> Vec<u8> {
    let mut jpeg = Vec::new();
    image::DynamicImage::ImageRgb8(image::RgbImage::new(w, h))
        .write_to(&mut Cursor::new(&mut jpeg), image::ImageFormat::Jpeg)
        .unwrap();
    let mut app1 = b"\xff\xe1\x00\x22Exif\0\0MM\0\x2a\0\0\0\x08\0\x01".to_vec();
    app1.extend_from_slice(b"\x01\x12\0\x03\0\0\0\x01\0");
    app1.push(orientation);
    app1.extend_from_slice(b"\0\0\0\0\0\0");
    jpeg.splice(2..2, app1);
    jpeg
}

#[test]
fn rt_252_exif_orientation_is_applied_before_resize() {
    let dimensions = |bytes: Vec<u8>| image::load_from_memory(&bytes).unwrap().dimensions();
    for orientation in [6, 8] {
        let out = transform(&oriented_jpeg(2, 3, orientation), None).unwrap();
        assert_eq!(dimensions(out), (3, 2), "orientation {orientation}");
        let out = transform(&oriented_jpeg(32, 16, orientation), Some(16)).unwrap();
        assert_eq!(dimensions(out), (16, 32), "orientation {orientation}");
    }
    let out = transform(&oriented_jpeg(2, 3, 1), None).unwrap();
    assert_eq!(dimensions(out), (2, 3));
}

fn soft_delete_schema() -> SchemaDef {
    serde_json::from_value(serde_json::json!({
        "tables": {
            "notes": {
                "fields": { "slug": { "type": "string" } },
                "indexes": [{ "name": "by_slug", "fields": ["slug"], "unique": true }],
                "softDelete": true
            }
        }
    }))
    .unwrap()
}

async fn bare_db(pool: &sqlx::PgPool) -> TestDb {
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    db::create_database(pool, &name).await.unwrap();
    wrap_test_db(name)
}

async fn run(pool: &sqlx::PgPool, db_name: &str, schema: &SchemaDef, step: Step) {
    execute_txn(
        pool,
        db_name,
        schema,
        &Transaction { steps: vec![step] },
        &PrincipalCtx::bypass(),
        None,
    )
    .await
    .unwrap();
}

/// `(slug, deleted)` per row, oldest first.
async fn rows(pool: &sqlx::PgPool, db_name: &str) -> Vec<(String, bool)> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"doc\"->>'slug', \"deleted_at\" IS NOT NULL FROM \"db_{db_name}\".\"t_notes\" ORDER BY \"created_at\", \"id\""
    )))
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn rt_237_snapshot_round_trip_keeps_soft_deletes() {
    let state = test_state().await;
    let pool = &state.pool;
    let source = bare_db(pool).await;
    let (schema, _) = rtdb_server::ddl::push_schema(pool, &source, soft_delete_schema())
        .await
        .unwrap();
    let insert = || Step::Insert {
        table: "notes".to_string(),
        doc: serde_json::json!({ "slug": "a" })
            .as_object()
            .unwrap()
            .clone(),
    };
    run(pool, &source, &schema, insert()).await;
    let (id,): (String,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT \"id\" FROM \"db_{}\".\"t_notes\"",
        source.as_str()
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    run(
        pool,
        &source,
        &schema,
        Step::Delete {
            table: "notes".to_string(),
            id,
        },
    )
    .await;
    // The unique key is free again once its first holder is soft-deleted.
    run(pool, &source, &schema, insert()).await;
    // Make the live row the older one, the order a plain created_at replay
    // cannot import.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"db_{}\".\"t_notes\" SET \"created_at\" = 1 WHERE \"deleted_at\" IS NULL",
        source.as_str()
    )))
    .execute(pool)
    .await
    .unwrap();

    let jsonl = snapshot::export_database(pool, &source, &schema)
        .await
        .unwrap();
    let stream = snapshot::export_stream(pool.clone(), source.to_string(), schema.clone()).unwrap();
    futures_util::pin_mut!(stream);
    let mut streamed = Vec::new();
    while let Some(chunk) = stream.next().await {
        streamed.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(String::from_utf8(streamed).unwrap(), jsonl);

    let target = bare_db(pool).await;
    snapshot::import_database(pool, &target, &jsonl, &ImportQuotas::default())
        .await
        .unwrap();

    let expected = vec![("a".to_string(), false), ("a".to_string(), true)];
    assert_eq!(rows(pool, &target).await, expected);
    // Stamps and versions survive too.
    let again = snapshot::export_database(pool, &target, &schema)
        .await
        .unwrap();
    assert_eq!(again, jsonl);
}
