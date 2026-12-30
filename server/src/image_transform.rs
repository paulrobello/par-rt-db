//! On-the-fly image transforms on storage serve (ENH-014). Pure-Rust decode →
//! resize → re-encode over the `image` crate, with a bounded-concurrency cache
//! (`TransformCache`, added later). HTTP-only; no committer/protocol involvement.

use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use image::metadata::Orientation;
use image::{DynamicImage, GenericImageView, ImageDecoder, ImageEncoder, ImageFormat, ImageReader};
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::error::RtDbError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fit {
    Cover,
    Contain,
    ScaleDown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutFormat {
    Jpeg,
    Png,
    Auto,
}

#[derive(Debug, Clone)]
pub struct TransformParams {
    pub w: Option<u32>,
    pub h: Option<u32>,
    pub fit: Fit,
    pub q: Option<u8>,
    pub format: OutFormat,
}

#[derive(Debug, Clone)]
pub struct TransformConfig {
    pub enabled: bool,
    pub max_dim: u32,
    pub max_pixels: u64,
    pub default_quality: u8,
}

impl TransformConfig {
    pub fn from_config(c: &Config) -> Self {
        Self {
            enabled: c.storage.image.enabled,
            max_dim: c.storage.image.max_dim,
            max_pixels: c.storage.image.max_pixels,
            default_quality: c.storage.image.default_quality,
        }
    }
}

#[derive(Debug)]
pub enum TransformError {
    NotImage,
    TooLarge,
    /// SEC-002: the payload is a **diagnostic only** — it carries `image` crate
    /// error text that can name codecs and internal buffer state. It is logged
    /// at the single call site in `resolve` and never placed in an `RtDbError`
    /// message, which is a fixed string.
    Internal(String),
}

impl TransformParams {
    /// SEC-003: deterministic textual form of this render, mixed into the
    /// signed-URL HMAC so a signature authorizes exactly one render rather than
    /// every render of the blob. Keys are emitted in sorted order with absent
    /// optionals omitted; `fit`/`format` are always present because `parse` has
    /// already resolved their defaults, so mint and serve agree byte-for-byte.
    /// An un-transformed serve (`parse` ⇒ `None`) canonicalizes to `""`.
    pub fn canonical(&self) -> String {
        let fit = match self.fit {
            Fit::Cover => "cover",
            Fit::Contain => "contain",
            Fit::ScaleDown => "scale-down",
        };
        let format = match self.format {
            OutFormat::Jpeg => "jpeg",
            OutFormat::Png => "png",
            OutFormat::Auto => "auto",
        };
        let mut out = format!("fit={fit}&format={format}");
        if let Some(h) = self.h {
            out.push_str(&format!("&h={h}"));
        }
        if let Some(q) = self.q {
            out.push_str(&format!("&q={q}"));
        }
        if let Some(w) = self.w {
            out.push_str(&format!("&w={w}"));
        }
        out
    }
}

/// Parse transform params from a query map. `Ok(None)` ⇒ passthrough (no
/// transform requested). `Err(BadRequest)` ⇒ invalid value.
impl TransformParams {
    pub fn parse(
        q: &std::collections::HashMap<String, String>,
        cfg: &TransformConfig,
    ) -> Result<Option<TransformParams>, RtDbError> {
        let get = |k: &str| q.get(k).map(|s| s.trim()).filter(|s| !s.is_empty());
        let bad = |m: &str| RtDbError::bad_request(m);

        let w = match get("w") {
            Some(v) => Some(
                v.parse::<u32>()
                    .map_err(|_| bad("w must be a positive integer"))?,
            ),
            None => None,
        };
        let h = match get("h") {
            Some(v) => Some(
                v.parse::<u32>()
                    .map_err(|_| bad("h must be a positive integer"))?,
            ),
            None => None,
        };
        let q = match get("q") {
            Some(v) => Some(
                v.parse::<u8>()
                    .map_err(|_| bad("q must be between 1 and 100"))?,
            ),
            None => None,
        };
        if let Some(v) = q
            && !(1..=100).contains(&v)
        {
            return Err(bad("q must be between 1 and 100"));
        }
        for v in [w, h].into_iter().flatten() {
            if v < 1 || v > cfg.max_dim {
                return Err(bad("w/h must be between 1 and max dim"));
            }
        }
        let fit = match get("fit") {
            None => Fit::Contain, // refined below when both w/h present
            Some("cover") => Fit::Cover,
            Some("contain") => Fit::Contain,
            Some("scale-down") => Fit::ScaleDown,
            Some(_) => return Err(bad("fit must be cover|contain|scale-down")),
        };
        let format = match get("format") {
            None => OutFormat::Auto,
            Some("jpeg") => OutFormat::Jpeg,
            Some("png") => OutFormat::Png,
            Some("auto") => OutFormat::Auto,
            Some(_) => return Err(bad("format must be jpeg|png|auto")),
        };

        // Passthrough iff no resize, no quality, and format is auto/absent.
        let resizing = w.is_some() || h.is_some();
        if !resizing && q.is_none() && format == OutFormat::Auto {
            return Ok(None);
        }
        // Default fit when omitted: cover if both dims given, else contain.
        let fit = if get("fit").is_none() && w.is_some() && h.is_some() {
            Fit::Cover
        } else {
            fit
        };
        Ok(Some(TransformParams {
            w,
            h,
            fit,
            q,
            format,
        }))
    }
}

fn pick_format(params: &TransformParams, src: ImageFormat) -> ImageFormat {
    match params.format {
        OutFormat::Jpeg => ImageFormat::Jpeg,
        OutFormat::Png => ImageFormat::Png,
        OutFormat::Auto => match src {
            ImageFormat::Jpeg => ImageFormat::Jpeg,
            ImageFormat::Png => ImageFormat::Png,
            _ => ImageFormat::Jpeg, // gif/bmp/webp → jpeg
        },
    }
}

/// Decoded bytes per pixel for `color` — the budget multiplier for
/// `max_pixels` (RT-141). Sized from the header's color type, which is the
/// decoder's OUTPUT color type, so the byte budget matches what the decode
/// actually allocates: a 16-bit RGBA source is 8 B/px, a grayscale one 1 B/px.
fn decoded_bytes_per_pixel(color: image::ColorType) -> u64 {
    use image::ColorType::*;
    match color {
        L8 => 1,
        La8 => 2,
        Rgb8 => 3,
        Rgba8 => 4,
        L16 => 2,
        La16 => 4,
        Rgb16 => 6,
        Rgba16 => 8,
        Rgb32F => 12,
        Rgba32F => 16,
        // `ColorType` is `#[non_exhaustive]`; a future variant decodes at an
        // unknown width, so budget for the worst case (16 B/px, RGBA32F).
        _ => 16,
    }
}

/// `Parameter` is what the GIF decoder answers for a header with no frame: an
/// undecodable upload like the others, not a server fault.
fn decode_error(error: image::ImageError) -> TransformError {
    use image::ImageError::*;
    match error {
        Limits(_) => TransformError::TooLarge,
        Decoding(_) | Unsupported(_) | IoError(_) | Parameter(_) => TransformError::NotImage,
        e => TransformError::Internal(e.to_string()),
    }
}

/// The format `apply` decodes a blob as: magic bytes first, then the stored
/// content type. `None` ⇒ not a supported image. A prefix of the blob is enough.
fn source_format(bytes: &[u8], content_type: Option<&str>) -> Option<ImageFormat> {
    let format = image::guess_format(bytes).ok().or_else(|| {
        content_type.and_then(|ct| match ct.split(';').next().unwrap_or("").trim() {
            "image/png" => Some(ImageFormat::Png),
            "image/jpeg" => Some(ImageFormat::Jpeg),
            "image/gif" => Some(ImageFormat::Gif),
            "image/bmp" => Some(ImageFormat::Bmp),
            "image/webp" => Some(ImageFormat::WebP),
            _ => None,
        })
    });
    format.filter(|f| {
        matches!(
            f,
            ImageFormat::Png
                | ImageFormat::Jpeg
                | ImageFormat::Gif
                | ImageFormat::Bmp
                | ImageFormat::WebP
        )
    })
}

/// Leading bytes read to tell whether a blob is an image; every magic number
/// `source_format` can match fits.
const SNIFF_BYTES: u64 = 64;

/// Decode → resize → re-encode. Pure + sync (run under `spawn_blocking`).
pub fn apply(
    bytes: &[u8],
    content_type: Option<&str>,
    params: &TransformParams,
    cfg: &TransformConfig,
) -> Result<(Vec<u8>, &'static str), TransformError> {
    let src_format = source_format(bytes, content_type).ok_or(TransformError::NotImage)?;

    // `max_image_width` and `max_image_height` are absolute guards; `max_alloc`
    // is a secondary bound on the decode buffer, sized from the header's color
    // type (RT-141). The `image` 0.25 API uses field assignment + the
    // non-Result `limits()` setter.
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(16_384);
    limits.max_image_height = Some(16_384);
    // `max_pixels` is a pixel cap, and `max_alloc` is a byte budget derived
    // from the header's color type: `max_pixels × decoded bytes per pixel`.
    // A fixed `× 4` budget silently halved the cap for 16-bit sources (RGBA16
    // decodes at 8 B/px, so a 12.96 MP image tripped a 100 MB budget under the
    // 25 MP cap). Read the header — dimensions AND color type — and refuse by
    // pixel count before any pixel is decoded; the decode pass below then
    // carries the per-type budget.
    let mut header = ImageReader::new(Cursor::new(bytes));
    header.set_format(src_format);
    header.limits(limits.clone());
    let (width, height, bytes_per_pixel) = {
        let decoder = header.into_decoder().map_err(decode_error)?;
        let (width, height) = decoder.dimensions();
        (width, height, decoded_bytes_per_pixel(decoder.color_type()))
    };
    // No encoder accepts an empty image.
    if width == 0 || height == 0 {
        return Err(TransformError::NotImage);
    }
    if u64::from(width) * u64::from(height) > cfg.max_pixels {
        return Err(TransformError::TooLarge);
    }
    limits.max_alloc = Some(cfg.max_pixels.saturating_mul(bytes_per_pixel));
    let mut reader = ImageReader::new(Cursor::new(bytes));
    reader.set_format(src_format);
    reader.limits(limits.clone());
    // `ImageReader::decode` drops the EXIF orientation, so decode through the
    // decoder and apply it before `resize`: `w`/`h` refer to the displayed
    // image, and the re-encoded output carries no EXIF.
    let mut decoder = reader.into_decoder().map_err(decode_error)?;
    // `into_decoder` skips the `max_alloc` reservation `decode` makes.
    limits
        .reserve(decoder.total_bytes())
        .and_then(|()| decoder.set_limits(limits))
        .map_err(decode_error)?;
    // Unreadable EXIF must not fail an image whose pixels decode.
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let mut img = DynamicImage::from_decoder(decoder).map_err(decode_error)?;
    img.apply_orientation(orientation);

    let img = resize(&img, params, cfg.max_pixels);

    let out_format = pick_format(params, src_format);
    let mut out = Vec::with_capacity(bytes.len() / 2);
    match out_format {
        ImageFormat::Jpeg => {
            let quality = params.q.unwrap_or(cfg.default_quality);
            let rgb = DynamicImage::ImageRgb8(img.to_rgb8());
            let encoder = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut out, quality);
            let (w, h) = rgb.dimensions();
            encoder
                .write_image(rgb.as_bytes(), w, h, image::ExtendedColorType::Rgb8)
                .map_err(|e| TransformError::Internal(e.to_string()))?;
            Ok((out, "image/jpeg"))
        }
        ImageFormat::Png => {
            img.write_to(&mut Cursor::new(&mut out), ImageFormat::Png)
                .map_err(|e| TransformError::Internal(e.to_string()))?;
            Ok((out, "image/png"))
        }
        _ => Err(TransformError::Internal("unsupported output format".into())),
    }
}

/// Resize per `fit`. Only-`w` scales to width; only-`h` to height.
/// `max_pixels` also bounds the intermediate a cover render may allocate.
fn resize(img: &DynamicImage, params: &TransformParams, max_pixels: u64) -> DynamicImage {
    use image::imageops::FilterType;
    let filter = FilterType::Triangle;
    let (ow, oh) = img.dimensions();
    let want_w = params.w.unwrap_or(u32::MAX);
    let want_h = params.h.unwrap_or(u32::MAX);
    if params.w.is_none() && params.h.is_none() {
        return img.clone();
    }
    match params.fit {
        Fit::Contain => {
            let (tw, th) = contain_target(ow, oh, want_w, want_h);
            image::imageops::resize(img, tw, th, filter).into()
        }
        Fit::ScaleDown => {
            let (tw, th) = contain_target(ow, oh, want_w, want_h);
            if tw >= ow && th >= oh {
                img.clone() // smaller than target → keep
            } else {
                image::imageops::resize(img, tw, th, filter).into()
            }
        }
        Fit::Cover => {
            // Only crop when both dims given; else behave like contain.
            if params.w.is_some() && params.h.is_some() {
                let scale = ((want_w as f64) / (ow as f64)).max((want_h as f64) / (oh as f64));
                let sw = ((ow as f64) * scale).round() as u32;
                let sh = ((oh as f64) * scale).round() as u32;
                if u64::from(sw) * u64::from(sh) > max_pixels {
                    // Crop the source first: scaling all of an extreme-aspect
                    // image before cropping it allocates without bound.
                    let cw = ((f64::from(want_w) / scale).round() as u32).clamp(1, ow);
                    let ch = ((f64::from(want_h) / scale).round() as u32).clamp(1, oh);
                    let window =
                        image::imageops::crop_imm(img, (ow - cw) / 2, (oh - ch) / 2, cw, ch);
                    return image::imageops::resize(&*window, want_w, want_h, filter).into();
                }
                let scaled = image::imageops::resize(img, sw, sh, filter);
                let (cw, ch) = (want_w.min(sw), want_h.min(sh));
                let x = (sw - cw) / 2;
                let y = (sh - ch) / 2;
                image::imageops::crop_imm(&scaled, x, y, cw, ch)
                    .to_image()
                    .into()
            } else {
                let (tw, th) = contain_target(ow, oh, want_w, want_h);
                image::imageops::resize(img, tw, th, filter).into()
            }
        }
    }
}

/// Fit within the box preserving aspect (the smaller scale wins).
fn contain_target(ow: u32, oh: u32, want_w: u32, want_h: u32) -> (u32, u32) {
    if ow == 0 || oh == 0 {
        return (ow, oh);
    }
    let sw = if want_w != u32::MAX {
        (want_w as f64) / (ow as f64)
    } else {
        f64::MAX
    };
    let sh = if want_h != u32::MAX {
        (want_h as f64) / (oh as f64)
    } else {
        f64::MAX
    };
    let s = sw.min(sh).min(1.0); // contain never upscales
    if s == f64::MAX {
        return (ow, oh);
    }
    let tw = ((ow as f64) * s).round().max(1.0) as u32;
    let th = ((oh as f64) * s).round().max(1.0) as u32;
    (tw.min(want_w).max(1), th.min(want_h).max(1))
}

/// Cached transformed bytes plus the derived content type. `Bytes` so a cache
/// hit hands out a cheap reference-counted handle rather than a copy.
#[derive(Debug, Clone)]
pub struct CachedImage {
    pub bytes: Bytes,
    pub content_type: &'static str,
}

/// SEC-002: the single place a `TransformError::Internal` becomes a client
/// error. The `image` crate's error text is logged against the blob it came
/// from; the returned envelope carries a fixed message (CWE-209).
fn internal_transform_error(db: &str, id: &str, detail: &str) -> RtDbError {
    tracing::warn!(db = %db, file_id = %id, detail = %detail, "image transform failed");
    RtDbError::internal("image transform failed")
}

/// Outcome of a transform-or-passthrough request.
pub enum Resolved {
    Transformed(CachedImage),
    /// Not a decodable image: the caller serves the original as a plain fetch.
    Raw,
}

/// Bounded-concurrency transform cache. Limits the number of in-flight
/// decode→resize→encode pipelines via an internal semaphore, memoizes the
/// results in a byte-weighted `moka` cache, and records hit/miss/error
/// counters on the shared `Metrics` instance.
pub struct TransformCache {
    cache: moka::future::Cache<String, CachedImage>,
    sem: Semaphore,
    cfg: TransformConfig,
    metrics: Arc<crate::metrics::Metrics>,
}

impl TransformCache {
    /// `cache_bytes` is the byte-weight cap (passed as `max_capacity`); the
    /// weigher makes it a proxy for total cached raster bytes. `concurrency`
    /// is the permit count for in-flight transforms (sourced from
    /// `Config::image_concurrency`).
    pub fn new(
        cfg: TransformConfig,
        cache_bytes: u64,
        concurrency: usize,
        metrics: Arc<crate::metrics::Metrics>,
    ) -> Self {
        let cache = moka::future::Cache::builder()
            .max_capacity(cache_bytes)
            .weigher(|_, v: &CachedImage| -> u32 { v.bytes.len().min(u32::MAX as usize) as u32 })
            .build();
        Self {
            cache,
            sem: Semaphore::new(concurrency.max(1)),
            cfg,
            metrics,
        }
    }

    pub fn cfg(&self) -> &TransformConfig {
        &self.cfg
    }

    /// `Ok(Transformed)` from cache or freshly computed; `Ok(Raw)` when the
    /// source is not a decodable image (serve the original bytes); `Err` for
    /// over-cap (`BadRequest`), not-found, or internal failure.
    pub async fn get_or_transform(
        &self,
        pool: &sqlx::PgPool,
        db: &str,
        id: &str,
        params: TransformParams,
    ) -> Result<Resolved, RtDbError> {
        // Cache key is the params' Debug repr — stable only while each field's
        // `{:?}` output stays fixed. A new param or a changed Debug repr must
        // extend/alter this format, or the cache will silently serve stale
        // entries for the old key shape.
        let key = format!(
            "{id}|{:?}|{:?}|{:?}|{:?}|{:?}",
            params.w, params.h, params.fit, params.q, params.format
        );
        if let Some(hit) = self.cache.get(&key).await {
            self.metrics.record_image_transform_hit();
            return Ok(Resolved::Transformed(hit));
        }
        // A non-image is served by streaming, so learn that from its first
        // bytes rather than reading the whole blob.
        let (head, ct) = crate::storage::get_range(pool, db, id, 0, SNIFF_BYTES - 1)
            .await?
            .ok_or_else(|| RtDbError::not_found("unknown file"))?;
        if source_format(&head, ct.as_deref()).is_none() {
            return Ok(Resolved::Raw);
        }
        // Bound concurrent decodes; 429 (Retry-After) if the queue stalls.
        let permit = match tokio::time::timeout(Duration::from_secs(5), self.sem.acquire()).await {
            Ok(Ok(p)) => p,
            _ => return Err(RtDbError::rate_limited(2)),
        };
        // Double-checked: a concurrent request may have populated the cache.
        if let Some(hit) = self.cache.get(&key).await {
            drop(permit);
            self.metrics.record_image_transform_hit();
            return Ok(Resolved::Transformed(hit));
        }
        let (bytes, ct) = crate::storage::get(pool, db, id)
            .await?
            .ok_or_else(|| RtDbError::not_found("unknown file"))?;
        let cfg = self.cfg.clone();
        let result =
            tokio::task::spawn_blocking(move || apply(&bytes, ct.as_deref(), &params, &cfg))
                .await
                .map_err(|e| {
                    // SEC-002 (same class): a `JoinError` from a panicked blocking task
                    // carries the panic payload in its `Display`, which can name a path
                    // or the input that tripped it. Route it through the same choke
                    // point as `TransformError::Internal` so the unauthenticated serve
                    // path returns only the fixed message.
                    self.metrics.record_image_transform_error();
                    internal_transform_error(db, id, &format!("transform join: {e}"))
                })?;
        drop(permit);
        match result {
            Ok((tbytes, tct)) => {
                let n = tbytes.len() as u64;
                let cached = CachedImage {
                    bytes: Bytes::from(tbytes),
                    content_type: tct,
                };
                self.cache.insert(key, cached.clone()).await;
                self.metrics.record_image_transform_miss(n);
                Ok(Resolved::Transformed(cached))
            }
            Err(TransformError::NotImage) => Ok(Resolved::Raw),
            Err(TransformError::TooLarge) => {
                self.metrics.record_image_transform_error();
                Err(RtDbError::bad_request(
                    "image exceeds max pixels for transform",
                ))
            }
            Err(TransformError::Internal(detail)) => {
                self.metrics.record_image_transform_error();
                Err(internal_transform_error(db, id, &detail))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{ImageBuffer, Luma, Rgb, Rgba};

    fn cfg() -> TransformConfig {
        TransformConfig {
            enabled: true,
            max_dim: 2048,
            max_pixels: 25_000_000,
            default_quality: 80,
        }
    }

    fn png_bytes(w: u32, h: u32) -> Vec<u8> {
        let img: ImageBuffer<Rgba<u8>, Vec<u8>> = ImageBuffer::new(w, h);
        let mut buf = Vec::new();
        image::DynamicImage::ImageRgba8(img)
            .write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
            .unwrap();
        buf
    }

    #[test]
    fn parse_none_when_no_params() {
        let q = std::collections::HashMap::new();
        assert!(TransformParams::parse(&q, &cfg()).unwrap().is_none());
    }

    #[test]
    fn parse_rejects_bad_values() {
        let c = cfg();
        let mk = |s: &str| {
            let mut q = std::collections::HashMap::new();
            q.insert("w".into(), s.into());
            q
        };
        assert!(TransformParams::parse(&mk("0"), &c).is_err());
        assert!(TransformParams::parse(&mk("99999"), &c).is_err());
        let mut q = std::collections::HashMap::new();
        q.insert("fit".into(), "bogus".into());
        assert!(TransformParams::parse(&q, &c).is_err());
        let mut q = std::collections::HashMap::new();
        q.insert("q".into(), "200".into());
        assert!(TransformParams::parse(&q, &c).is_err());
    }

    // IMP-013: an unparsable quality used to be "q must be 1..=100" while an
    // out-of-range one was "q must be between 1 and 100" — one constraint,
    // two messages. Both now read the same.
    #[test]
    fn quality_has_one_message_for_unparsable_and_out_of_range() {
        let c = cfg();
        let message = |value: &str| {
            let mut q = std::collections::HashMap::new();
            q.insert("q".into(), value.into());
            TransformParams::parse(&q, &c)
                .expect_err("invalid quality must be rejected")
                .message
        };
        let reference = message("0");
        assert_eq!(reference, "q must be between 1 and 100");
        for value in ["abc", "-1", "101", "1.5", ""] {
            // An empty value is "absent" by design; everything else is rejected.
            if !value.is_empty() {
                assert_eq!(message(value), reference, "q={value}");
            }
        }
    }

    #[test]
    fn apply_contain_fits_within_box() {
        let c = cfg();
        let src = png_bytes(400, 200);
        let p = TransformParams {
            w: Some(100),
            h: Some(100),
            fit: Fit::Contain,
            q: None,
            format: OutFormat::Auto,
        };
        let (out, ct) = apply(&src, Some("image/png"), &p, &c).unwrap();
        assert_eq!(ct, "image/png");
        let d = image::load_from_memory(&out).unwrap();
        assert_eq!(d.dimensions(), (100, 50)); // 2:1 aspect preserved, width-bound
    }

    #[test]
    fn apply_cover_crops_to_exact() {
        let c = cfg();
        let src = png_bytes(400, 200);
        let p = TransformParams {
            w: Some(100),
            h: Some(100),
            fit: Fit::Cover,
            q: None,
            format: OutFormat::Auto,
        };
        let (out, _) = apply(&src, Some("image/png"), &p, &c).unwrap();
        assert_eq!(
            image::load_from_memory(&out).unwrap().dimensions(),
            (100, 100)
        );
    }

    // cover scales the source up to the box before cropping; for an extreme
    // aspect ratio that intermediate is billions of pixels unless the source is
    // cropped first.
    #[test]
    fn apply_cover_of_extreme_aspect_source_is_bounded() {
        let c = cfg();
        for (w, h) in [(1, 16_384), (16_384, 1)] {
            let src = png_bytes(w, h);
            let p = TransformParams {
                w: Some(2048),
                h: Some(2048),
                fit: Fit::Cover,
                q: None,
                format: OutFormat::Auto,
            };
            let (out, _) = apply(&src, Some("image/png"), &p, &c).unwrap();
            assert_eq!(
                image::load_from_memory(&out).unwrap().dimensions(),
                (2048, 2048),
                "{w}x{h}"
            );
        }
    }

    #[test]
    fn apply_scale_down_never_upscales() {
        let c = cfg();
        let src = png_bytes(50, 50);
        let p = TransformParams {
            w: Some(200),
            h: Some(200),
            fit: Fit::ScaleDown,
            q: None,
            format: OutFormat::Auto,
        };
        let (out, _) = apply(&src, Some("image/png"), &p, &c).unwrap();
        assert_eq!(
            image::load_from_memory(&out).unwrap().dimensions(),
            (50, 50)
        );
    }

    #[test]
    fn apply_format_jpeg_with_quality() {
        let c = cfg();
        let src = png_bytes(100, 100);
        let p = TransformParams {
            w: None,
            h: None,
            fit: Fit::Contain,
            q: Some(40),
            format: OutFormat::Jpeg,
        };
        let (out, ct) = apply(&src, Some("image/png"), &p, &c).unwrap();
        assert_eq!(ct, "image/jpeg");
        assert_eq!(image::guess_format(&out).unwrap(), image::ImageFormat::Jpeg);
    }

    #[test]
    fn apply_non_image_returns_not_image() {
        let c = cfg();
        let p = TransformParams {
            w: Some(10),
            h: None,
            fit: Fit::Contain,
            q: None,
            format: OutFormat::Auto,
        };
        assert!(matches!(
            apply(b"not an image", None, &p, &c),
            Err(TransformError::NotImage)
        ));
    }

    /// A GIF whose logical screen is zero on one side, around a 1x1 frame.
    fn gif_with_screen(width: u8, height: u8) -> Vec<u8> {
        let mut gif = b"GIF89a".to_vec();
        gif.extend_from_slice(&[width, 0, height, 0, 0x80, 0, 0]);
        gif.extend_from_slice(&[0, 0, 0, 255, 255, 255]);
        gif.extend_from_slice(&[0x2c, 0, 0, 0, 0, 1, 0, 1, 0, 0]);
        gif.extend_from_slice(&[2, 2, 0x44, 0x01, 0, 0x3b]);
        gif
    }

    #[test]
    fn apply_zero_width_or_height_returns_not_image() {
        for (width, height) in [(0, 1), (1, 0)] {
            let result = apply(
                &gif_with_screen(width, height),
                Some("image/gif"),
                &shrink_to(8),
                &cfg(),
            );
            assert!(
                matches!(result, Err(TransformError::NotImage)),
                "{width}x{height}: {result:?}"
            );
        }
        // The same bytes with a real screen transform.
        apply(
            &gif_with_screen(1, 1),
            Some("image/gif"),
            &shrink_to(8),
            &cfg(),
        )
        .expect("a valid GIF");
    }

    #[test]
    fn apply_over_pixel_cap_returns_too_large() {
        let c = TransformConfig {
            enabled: true,
            max_dim: 2048,
            max_pixels: 10_000,
            default_quality: 80,
        };
        let src = png_bytes(200, 200); // 40k px > 10k cap
        let p = TransformParams {
            w: Some(50),
            h: None,
            fit: Fit::Contain,
            q: None,
            format: OutFormat::Auto,
        };
        assert!(matches!(
            apply(&src, Some("image/png"), &p, &c),
            Err(TransformError::TooLarge)
        ));
    }

    // RT-027: `max_pixels` is a pixel cap. Only `max_alloc` bounded the decode
    // before the header check existed; RT-141 sizes `max_alloc` from the
    // header's color type, so each of the sources below — over the 20,000-pixel
    // cap — is refused by the pixel check regardless of its channel depth.
    fn gray_png_bytes(w: u32, h: u32) -> Vec<u8> {
        let img: ImageBuffer<Luma<u8>, Vec<u8>> = ImageBuffer::new(w, h);
        let mut buf = Vec::new();
        image::DynamicImage::ImageLuma8(img)
            .write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
            .unwrap();
        buf
    }

    fn rgb_png_bytes(w: u32, h: u32) -> Vec<u8> {
        let img: ImageBuffer<Rgb<u8>, Vec<u8>> = ImageBuffer::new(w, h);
        let mut buf = Vec::new();
        image::DynamicImage::ImageRgb8(img)
            .write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
            .unwrap();
        buf
    }

    fn pixel_cap() -> TransformConfig {
        TransformConfig {
            max_pixels: 20_000,
            ..cfg()
        }
    }

    fn shrink_to(width: u32) -> TransformParams {
        TransformParams {
            w: Some(width),
            h: None,
            fit: Fit::Contain,
            q: None,
            format: OutFormat::Auto,
        }
    }

    #[test]
    fn apply_refuses_grayscale_source_over_the_pixel_cap() {
        // 30,000 px = 30,000 decoded bytes.
        let src = gray_png_bytes(200, 150);
        assert!(matches!(
            apply(&src, Some("image/png"), &shrink_to(10), &pixel_cap()),
            Err(TransformError::TooLarge)
        ));
    }

    #[test]
    fn apply_refuses_rgb_source_over_the_pixel_cap() {
        // 22,500 px = 67,500 decoded bytes.
        let src = rgb_png_bytes(150, 150);
        assert!(matches!(
            apply(&src, Some("image/png"), &shrink_to(10), &pixel_cap()),
            Err(TransformError::TooLarge)
        ));
    }

    fn rgba16_png_bytes(w: u32, h: u32) -> Vec<u8> {
        let img: ImageBuffer<Rgba<u16>, Vec<u16>> = ImageBuffer::new(w, h);
        let mut buf = Vec::new();
        image::DynamicImage::ImageRgba16(img)
            .write_to(&mut std::io::Cursor::new(&mut buf), image::ImageFormat::Png)
            .expect("encode rgba16 png");
        buf
    }

    // RT-141: the decode budget is `max_pixels × decoded bytes per pixel`,
    // sized from the header's color type. A 16-bit RGBA source just under the
    // pixel cap decodes at 8 B/px — 156.8 KB for 19,600 px — which blew the
    // old fixed `× 4` budget (80 KB) and mislabeled a sub-cap image "exceeds
    // max pixels". Under the cap it must transform; over it, still refused.
    #[test]
    fn apply_accepts_rgba16_source_just_under_the_pixel_cap() {
        // 19,600 px = 156,800 decoded bytes, over the old 80,000-byte budget.
        let src = rgba16_png_bytes(140, 140);
        let served = apply(&src, Some("image/png"), &shrink_to(10), &pixel_cap());
        assert!(
            matches!(&served, Ok((bytes, mime)) if !bytes.is_empty() && mime.starts_with("image/")),
            "16-bit RGBA under the pixel cap must transform, got {:?}",
            served.as_ref().err()
        );
    }

    #[test]
    fn apply_refuses_rgba16_source_over_the_pixel_cap() {
        // 22,500 px > the 20,000-pixel cap.
        let src = rgba16_png_bytes(150, 150);
        assert!(matches!(
            apply(&src, Some("image/png"), &shrink_to(10), &pixel_cap()),
            Err(TransformError::TooLarge)
        ));
    }

    #[test]
    fn apply_keeps_a_grayscale_source_at_or_under_the_pixel_cap() {
        // 19,881 px.
        let src = gray_png_bytes(141, 141);
        let (out, _) = apply(&src, Some("image/png"), &shrink_to(10), &pixel_cap()).unwrap();
        assert_eq!(
            image::load_from_memory(&out).unwrap().dimensions(),
            (10, 10)
        );
    }

    /// SEC-002 (CWE-209): the `image` crate's error text must never reach the
    /// client. `internal_transform_error` is the sole place a
    /// `TransformError::Internal` becomes an `RtDbError`, so asserting its
    /// message is fixed covers every leak path out of `apply`.
    #[test]
    fn internal_transform_error_message_is_generic() {
        let detail = "Format error decoding Jpeg: /secret/path/blob.jpg: invalid marker 0xFF";
        let err = internal_transform_error("acme", "file_123", detail);
        assert_eq!(err.message, "image transform failed");
        assert!(
            !err.message.contains("Jpeg") && !err.message.contains("/secret/path"),
            "internal detail leaked into the client envelope: {}",
            err.message
        );
    }

    /// A panicking blocking task yields a `JoinError` whose `Display` carries
    /// the panic payload. `get_or_transform` routes that through
    /// `internal_transform_error`, so the unauthenticated serve path sees the
    /// same fixed message as any other internal transform failure.
    #[tokio::test]
    async fn join_error_message_is_generic() {
        let join_err = tokio::task::spawn_blocking(|| -> () {
            panic!("/secret/path/blob.jpg tripped the decoder")
        })
        .await
        .expect_err("a panicking blocking task yields a JoinError");
        let detail = format!("transform join: {join_err}");
        assert!(
            detail.contains("/secret/path"),
            "the panic payload must reach the LOG side, else this test proves nothing: {detail}"
        );
        let err = internal_transform_error("acme", "file_123", &detail);
        assert_eq!(err.message, "image transform failed");
        assert!(
            !err.message.contains("/secret/path"),
            "panic payload leaked into the client envelope: {}",
            err.message
        );
    }

    /// RT-071: a truncated PNG or WebP surfaces `ImageError::IoError`
    /// (unexpected end of file) from the reader. Like GIF and JPEG, it is a
    /// stored-bytes problem classified as `NotImage`, never `Internal`.
    #[test]
    fn apply_on_truncated_png_and_webp_is_not_image() {
        let c = cfg();
        let p = shrink_to(8);
        let png = png_bytes(32, 32);
        for cut in [1, 8, png.len() / 2] {
            assert!(
                matches!(
                    apply(&png[..cut], Some("image/png"), &p, &c),
                    Err(TransformError::NotImage)
                ),
                "png cut at {cut} must be NotImage"
            );
        }
        let webp: &[u8] = b"RIFF\x1a\x00\x00\x00WEBPVP8L";
        for cut in [1, 8, webp.len()] {
            assert!(
                matches!(
                    apply(&webp[..cut], Some("image/webp"), &p, &c),
                    Err(TransformError::NotImage)
                ),
                "webp cut at {cut} must be NotImage"
            );
        }
    }

    /// A corrupt image body is classified as `NotImage` (served raw), not as an
    /// `Internal` carrying decoder text.
    #[test]
    fn apply_on_corrupt_jpeg_does_not_produce_internal() {
        let c = cfg();
        let p = TransformParams {
            w: Some(10),
            h: None,
            fit: Fit::Contain,
            q: None,
            format: OutFormat::Auto,
        };
        // A valid JPEG SOI marker followed by garbage: sniffs as JPEG, fails to
        // decode.
        let mut corrupt = vec![0xFF, 0xD8, 0xFF, 0xE0];
        corrupt.extend_from_slice(&[0u8; 64]);
        assert!(
            !matches!(
                apply(&corrupt, Some("image/jpeg"), &p, &c),
                Err(TransformError::Internal(_))
            ),
            "a corrupt source must not surface decoder text as Internal"
        );
    }
}
