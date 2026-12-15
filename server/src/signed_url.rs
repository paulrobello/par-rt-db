//! Signed, time-limited storage URLs.
//!
//! A signed URL is `GET /storage/{id}?exp=<unix-ms>&sig=<hex>` where
//! `sig = HMAC-SHA256(signing_key, "{id}.{exp}.{transform}")`. `transform` is
//! the canonical form of the image-transform params the URL renders with
//! (`TransformParams::canonical`), empty for an un-transformed serve — SEC-003:
//! without it one signature authorized every render of the blob, so a caller
//! could turn a thumbnail capability into a full-resolution one, or into an
//! unbounded set of distinct decode/encode jobs. The signing key is derived
//! once at boot from the server's required `admin_key` and held on `AppState`,
//! so the feature needs no extra configuration. Rotating `admin_key` changes the
//! derived key and invalidates every outstanding signed URL (a desirable
//! "revoke all signed access" side effect).
//!
//! `transform` is derived from `parse()`, which knows nothing about the
//! `RTDB_IMAGE_TRANSFORMS_ENABLED` kill switch, so the serve route
//! (`http_api::serve_public`) rejects a signed request that asks for a render
//! while transforms are disabled — otherwise the serve path would skip the
//! transform and return the full-resolution original against a signature
//! minted for a thumbnail. See
//! docs/superpowers/specs/2026-08-08-signed-storage-urls-design.md.

use crate::error::RtDbError;

/// Domain-separation label mixed into key derivation so a signed URL (which
/// exposes only `id`, `exp`, and the signature — never the key) cannot be
/// turned into an admin credential, and `admin_key` is never placed directly on
/// the public serve path.
const LABEL: &[u8] = b"rtdb-storage-signing-v1";

/// Default TTL when a mint request omits `ttlSeconds`: 1 hour.
pub const DEFAULT_SIGNED_URL_TTL_SECS: u64 = 3600;

/// Upper bound on a minted TTL: 7 days. A compile-time const (not an env knob)
/// keeps the feature zero-config; raising it is a code change.
pub const MAX_SIGNED_URL_TTL_SECS: u64 = 7 * 24 * 60 * 60;

/// Resolve the `ttlSeconds` query parameter of a signed-URL mint. Absent (or
/// empty) selects [`DEFAULT_SIGNED_URL_TTL_SECS`]; a whole number of seconds
/// is clamped to `[1, MAX_SIGNED_URL_TTL_SECS]`. Anything else is a
/// `BAD_REQUEST` rather than a silent default: a typo must not mint an
/// hour-long public URL the caller never asked for.
pub fn ttl_from_param(raw: Option<&str>) -> Result<u64, RtDbError> {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return Ok(DEFAULT_SIGNED_URL_TTL_SECS);
    };
    let secs: i64 = raw
        .parse()
        .map_err(|_| RtDbError::bad_request("ttlSeconds must be a whole number of seconds"))?;
    Ok(secs.clamp(1, MAX_SIGNED_URL_TTL_SECS as i64) as u64)
}

/// Whole seconds a cache may keep a response served under a signature that
/// expires at `exp_ms`: the time left, rounded DOWN so a cached copy is never
/// fresh past `exp`. Zero once less than a second remains.
pub fn cache_max_age_secs(exp_ms: i64, now_ms: i64) -> u64 {
    exp_ms.saturating_sub(now_ms).max(0) as u64 / 1000
}

/// Derives the storage signing key from `admin_key`. Two-level HKDF-style
/// derivation: the label is HMAC'd under the raw admin key, and the result
/// becomes the HMAC key for signing URLs. `ring::hmac::Key` is `Send + Sync`,
/// so it is safe to share via `Arc<ring::hmac::Key>` on `AppState`.
pub fn derive_key(admin_key: &str) -> ring::hmac::Key {
    let seed = ring::hmac::sign(
        &ring::hmac::Key::new(ring::hmac::HMAC_SHA256, admin_key.as_bytes()),
        LABEL,
    );
    ring::hmac::Key::new(ring::hmac::HMAC_SHA256, seed.as_ref())
}

/// Hex HMAC-SHA256 over `"{id}.{exp}.{transform}"`. Hex (not base64) keeps the
/// URL free of `+/=` URL-encoding hazards. `transform` is
/// `TransformParams::canonical()`, or `""` for an un-transformed serve.
pub fn sign(key: &ring::hmac::Key, id: &str, exp_ms: i64, transform: &str) -> String {
    let msg = format!("{id}.{exp_ms}.{transform}");
    hex::encode(ring::hmac::sign(key, msg.as_bytes()).as_ref())
}

/// Constant-time verification. Returns `false` for a non-hex signature, a
/// mismatched key, or any difference in `id`/`exp`/`transform` (the compare
/// itself is constant-time via `ring::hmac::verify`; the `false` return for bad
/// hex is not timing-sensitive because it reveals only "malformed", not a
/// near-miss).
pub fn verify(
    key: &ring::hmac::Key,
    id: &str,
    exp_ms: i64,
    transform: &str,
    sig_hex: &str,
) -> bool {
    let Ok(sig_bytes) = hex::decode(sig_hex) else {
        return false;
    };
    let msg = format!("{id}.{exp_ms}.{transform}");
    ring::hmac::verify(key, msg.as_bytes(), &sig_bytes).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXP: i64 = 1_700_000_000_000;

    // IMP-013: an unparsable `ttlSeconds` used to fall back to the 1h default
    // silently, so a typo minted an hour-long public URL.
    #[test]
    fn ttl_param_absent_or_empty_is_the_default() {
        assert_eq!(ttl_from_param(None).unwrap(), DEFAULT_SIGNED_URL_TTL_SECS);
        assert_eq!(
            ttl_from_param(Some("")).unwrap(),
            DEFAULT_SIGNED_URL_TTL_SECS
        );
        assert_eq!(
            ttl_from_param(Some("  ")).unwrap(),
            DEFAULT_SIGNED_URL_TTL_SECS
        );
    }

    #[test]
    fn ttl_param_integers_are_clamped() {
        assert_eq!(ttl_from_param(Some("60")).unwrap(), 60);
        assert_eq!(ttl_from_param(Some("-5")).unwrap(), 1);
        assert_eq!(ttl_from_param(Some("0")).unwrap(), 1);
        assert_eq!(
            ttl_from_param(Some("999999999")).unwrap(),
            MAX_SIGNED_URL_TTL_SECS
        );
    }

    #[test]
    fn ttl_param_non_integers_are_bad_request() {
        for raw in ["abc", "1.5", "1e3", "60s", "+", "0x10"] {
            let err = ttl_from_param(Some(raw)).expect_err("must be rejected");
            assert_eq!(err.code, crate::error::ErrorCode::BadRequest, "{raw}");
            assert_eq!(
                err.message, "ttlSeconds must be a whole number of seconds",
                "{raw}"
            );
        }
    }

    // RT-029: a signed response may be cached only for as long as its
    // signature is valid, and the bound rounds down — a signature with 999 ms
    // left must not be advertised as a full second of freshness.
    #[test]
    fn cache_max_age_is_the_time_left_rounded_down() {
        assert_eq!(cache_max_age_secs(EXP, EXP - 60_000), 60);
        assert_eq!(cache_max_age_secs(EXP, EXP - 59_999), 59);
        assert_eq!(cache_max_age_secs(EXP, EXP - 999), 0);
        assert_eq!(cache_max_age_secs(EXP, EXP), 0);
        assert_eq!(cache_max_age_secs(EXP, EXP + 5_000), 0);
    }

    #[test]
    fn sign_verify_roundtrip() {
        let key = derive_key("secret-admin-key");
        let sig = sign(&key, "fileid123", EXP, "");
        assert!(verify(&key, "fileid123", EXP, "", &sig));
    }

    #[test]
    fn verify_rejects_tampered_signature() {
        let key = derive_key("secret-admin-key");
        let sig = sign(&key, "fileid123", EXP, "");
        // Flip the last hex digit to a different valid hex char.
        let mut chars: Vec<char> = sig.chars().collect();
        let last_idx = chars.len() - 1;
        let last = chars[last_idx];
        chars[last_idx] = if last == '0' { '1' } else { '0' };
        let tampered: String = chars.into_iter().collect();
        assert!(!verify(&key, "fileid123", EXP, "", &tampered));
    }

    #[test]
    fn verify_rejects_tampered_id() {
        let key = derive_key("secret-admin-key");
        let sig = sign(&key, "fileid123", EXP, "");
        assert!(!verify(&key, "tampered", EXP, "", &sig));
    }

    #[test]
    fn verify_rejects_tampered_exp() {
        let key = derive_key("secret-admin-key");
        let sig = sign(&key, "fileid123", EXP, "");
        assert!(!verify(&key, "fileid123", EXP + 1, "", &sig));
    }

    #[test]
    fn verify_rejects_different_key() {
        let sig = sign(&derive_key("key-a"), "fileid123", EXP, "");
        assert!(!verify(&derive_key("key-b"), "fileid123", EXP, "", &sig));
    }

    #[test]
    fn verify_rejects_mismatched_transform() {
        // SEC-003: a signature minted for one render must not verify for a
        // different render, nor for the un-transformed blob.
        let key = derive_key("secret-admin-key");
        let sig = sign(&key, "fileid123", EXP, "fit=cover&format=auto&w=100");
        assert!(verify(
            &key,
            "fileid123",
            EXP,
            "fit=cover&format=auto&w=100",
            &sig
        ));
        assert!(!verify(
            &key,
            "fileid123",
            EXP,
            "fit=cover&format=auto&w=200",
            &sig
        ));
        assert!(!verify(&key, "fileid123", EXP, "", &sig));
        // And an un-transformed signature must not authorize a transform.
        let plain = sign(&key, "fileid123", EXP, "");
        assert!(!verify(
            &key,
            "fileid123",
            EXP,
            "fit=cover&format=auto&w=100",
            &plain
        ));
    }

    #[test]
    fn verify_rejects_non_hex_signature() {
        let key = derive_key("secret-admin-key");
        assert!(!verify(&key, "fileid123", EXP, "", "not-hex!!"));
    }
}
