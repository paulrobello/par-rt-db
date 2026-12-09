//! Versioned par-mesh policy. NULL capability preserves legacy authority.

pub use par_rt_db_core::host_capability::HostCapability;
use serde_json::{Map, Value};

use crate::auth::PrincipalCtx;
use crate::dsl::{EqBind, Step};
use crate::error::RtDbError;
use crate::schema::{FieldType, TableDef};

pub fn component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 32
        && (value.as_bytes()[0].is_ascii_lowercase() || value.as_bytes()[0].is_ascii_digit())
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

#[derive(Debug, PartialEq, Eq)]
struct Address<'a> {
    name: &'a str,
    host: &'a str,
    project: &'a str,
}

/// Parses `name@host:project`. `*` is valid ONLY in the name position, and
/// only when `wildcard` is set (`to_addr`). A wildcard project (`*@host:*`) is
/// rejected by design: this is a contractual restriction of `ParMeshV1`, not a
/// gap. `routing()` requires `to_addr` to carry the same concrete project as
/// `target`, and `sql_visibility()`'s read-lane regex likewise allows `*` only
/// in the name position. Clients expand a project-wide broadcast into concrete
/// per-project scopes (`*@host:<project>`) instead of storing `*@host:*`.
fn address(value: &str, wildcard: bool) -> Option<Address<'_>> {
    let (name, rest) = value.split_once('@')?;
    let (host, project) = rest.split_once(':')?;
    (component(host) && component(project) && (component(name) || (wildcard && name == "*")))
        .then_some(Address {
            name,
            host,
            project,
        })
}

fn text<'a>(doc: &'a Value, field: &str) -> Option<&'a str> {
    doc.get(field)?.as_str()
}

fn routing(doc: &Value) -> Option<Address<'_>> {
    let sender = address(text(doc, "from_addr")?, false)?;
    let target = address(text(doc, "target")?, false)?;
    let to = address(text(doc, "to_addr")?, true)?;
    (text(doc, "host")? == target.host
        && to.host == target.host
        && to.project == target.project
        && (to.name == "*" || to.name == target.name))
        .then_some(sender)
}

pub fn host_visible(doc: &Value, capability: Option<&HostCapability>, table: &str) -> bool {
    let Some(HostCapability::ParMeshV1 { host }) = capability else {
        return true;
    };
    if !component(host) {
        return false;
    }
    match table {
        "agents" => true,
        "messages" => routing(doc)
            .is_some_and(|sender| sender.host == host || text(doc, "host") == Some(host)),
        _ => false,
    }
}

/// A `parMeshV1` refusal. The leading clause is stable so a client matching on
/// it keeps working; what follows names the host and the surface this
/// credential may use, so a wrong credential reads as a configuration fault.
pub fn denied(capability: &HostCapability, permitted: &str) -> RtDbError {
    let HostCapability::ParMeshV1 { host } = capability;
    RtDbError::forbidden(format!(
        "operation is not permitted by host capability parMeshV1 (host \"{host}\"): {permitted}"
    ))
}

const DOCUMENTS: &str = "this token may only read and write the agents and messages tables";

pub fn document_table(ctx: &PrincipalCtx, table: &str) -> Result<(), RtDbError> {
    if let Some(capability @ HostCapability::ParMeshV1 { host }) = &ctx.host_capability
        && (!component(host) || !matches!(table, "agents" | "messages"))
    {
        return Err(denied(capability, DOCUMENTS));
    }
    Ok(())
}

pub fn non_document(ctx: &PrincipalCtx) -> Result<(), RtDbError> {
    match &ctx.host_capability {
        Some(capability) => Err(denied(capability, DOCUMENTS)),
        None => Ok(()),
    }
}

pub fn operation(ctx: &PrincipalCtx, step: &Step) -> Result<(), RtDbError> {
    let Some(capability) = &ctx.host_capability else {
        return Ok(());
    };
    match step {
        Step::Insert { table, .. }
        | Step::Patch { table, .. }
        | Step::ExpectVersion { table, .. }
        | Step::ExpectFields { table, .. }
        | Step::ExpectAbsent { table, .. } => document_table(ctx, table),
        _ => Err(denied(
            capability,
            "this token may only insert and patch the agents and messages tables",
        )),
    }
}

const AGENT_STRINGS: &[&str] = &[
    "addr",
    "name",
    "host",
    "project",
    "harness",
    "delivery",
    "status",
    "session_ref",
    "socket",
];
const MESSAGE_STRINGS: &[&str] = &[
    "msgid",
    "from_addr",
    "to_addr",
    "target",
    "host",
    "priority",
    "subject",
    "body",
    "trace",
    "state",
    "ack_note",
];

pub fn schema_contract(ctx: &PrincipalCtx, table: &str, def: &TableDef) -> Result<(), RtDbError> {
    let Some(capability) = &ctx.host_capability else {
        return Ok(());
    };
    document_table(ctx, table)?;
    let (strings, numbers): (&[&str], &[&str]) = if table == "agents" {
        (AGENT_STRINGS, &["last_seen_ms", "expires_ms"])
    } else {
        (MESSAGE_STRINGS, &["ts_ms", "delivered_ms", "acked_ms"])
    };
    if strings
        .iter()
        .any(|f| !matches!(def.fields.get(*f), Some(FieldType::String)))
        || numbers
            .iter()
            .any(|f| !matches!(def.fields.get(*f), Some(FieldType::Number)))
    {
        return Err(denied(
            capability,
            "the agents and messages tables must keep the par-mesh field types",
        ));
    }
    Ok(())
}

fn own_agent(doc: &Value, host: &str) -> bool {
    address(text(doc, "addr").unwrap_or(""), false).is_some_and(|a| {
        a.host == host
            && text(doc, "host") == Some(host)
            && text(doc, "name") == Some(a.name)
            && text(doc, "project") == Some(a.project)
    })
}

pub fn insert(ctx: &PrincipalCtx, table: &str, doc: &Map<String, Value>) -> Result<(), RtDbError> {
    let Some(capability @ HostCapability::ParMeshV1 { host }) = &ctx.host_capability else {
        return Ok(());
    };
    let doc = Value::Object(doc.clone());
    let allowed = match table {
        "agents" => own_agent(&doc, host),
        "messages" => {
            routing(&doc).is_some_and(|sender| sender.host == host)
                && text(&doc, "state") == Some("queued")
                && doc["delivered_ms"].as_f64() == Some(0.0)
                && doc["acked_ms"].as_f64() == Some(0.0)
                && text(&doc, "ack_note") == Some("")
                && matches!(text(&doc, "priority"), Some("next-turn" | "interrupt"))
        }
        _ => false,
    };
    if allowed {
        Ok(())
    } else {
        Err(denied(
            capability,
            "this token may only insert agent records for its own host and the queued messages it sends",
        ))
    }
}

/// Length cap for the caller-supplied string stamps the policy admits — the
/// delivered-transition `claim_id` (SEC-004) and the acked-transition
/// `ack_note` (same unbounded-string class, capped here rather than leaning
/// on downstream document-size quotas). Values are opaque to the server, so
/// the cap only needs to comfortably exceed any real id or note format.
const MAX_STAMP_LEN: usize = 128;

pub fn patch(
    ctx: &PrincipalCtx,
    table: &str,
    previous: &Value,
    candidate: &Map<String, Value>,
    fields: &Map<String, Value>,
) -> Result<(), RtDbError> {
    let Some(capability @ HostCapability::ParMeshV1 { host }) = &ctx.host_capability else {
        return Ok(());
    };
    let allowed = match table {
        "agents" => own_agent(previous, host) && own_agent(&Value::Object(candidate.clone()), host),
        "messages" => message_patch_allowed(host, previous, candidate, fields),
        _ => false,
    };
    if allowed {
        Ok(())
    } else {
        Err(denied(
            capability,
            "this token may only patch agent records that belong to its own host and the delivery state of messages addressed to it",
        ))
    }
}

/// Invariants every message patch must hold regardless of the target state:
/// the stored row routes, this host is its recipient, the candidate carries
/// every patched field, and the patch changed nothing else. Only then does the
/// per-state rule decide which transition is admitted.
fn message_patch_allowed(
    host: &str,
    previous: &Value,
    candidate: &Map<String, Value>,
    fields: &Map<String, Value>,
) -> bool {
    routing(previous).is_some()
        && fields
            .iter()
            .all(|(key, value)| candidate.get(key) == Some(value))
        && previous.as_object().is_some_and(|old| {
            // An unset optional field is an absent key, so a delivered
            // claim stamping `claim_id` onto a doc stored without it
            // grows the candidate by exactly that one key.
            candidate.len()
                == old.len()
                    + usize::from(
                        candidate.contains_key("claim_id") && !old.contains_key("claim_id"),
                    )
                && old.iter().all(|(key, value)| {
                    fields.contains_key(key) || candidate.get(key) == Some(value)
                })
        })
        && text(previous, "host") == Some(host)
        && match fields.get("state").and_then(Value::as_str) {
            Some("delivered") => allow_delivered(previous, fields),
            Some("acked") => allow_acked(previous, fields),
            Some("expired") => allow_expired(previous, fields),
            Some("queued") => allow_queued(previous, fields),
            _ => false,
        }
}

/// `queued -> delivered`, optionally stamping a bounded string `claim_id`.
fn allow_delivered(previous: &Value, fields: &Map<String, Value>) -> bool {
    text(previous, "state") == Some("queued")
        && positive(fields.get("delivered_ms"))
        && match fields.len() {
            2 => true,
            3 => fields
                .get("claim_id")
                .is_some_and(|v| v.as_str().is_some_and(|id| id.len() <= MAX_STAMP_LEN)),
            _ => false,
        }
}

/// `queued | delivered -> acked`, stamping a bounded string `ack_note`.
fn allow_acked(previous: &Value, fields: &Map<String, Value>) -> bool {
    matches!(text(previous, "state"), Some("queued" | "delivered"))
        && fields.len() == 3
        && positive(fields.get("acked_ms"))
        && fields
            .get("ack_note")
            .is_some_and(|v| v.as_str().is_some_and(|note| note.len() <= MAX_STAMP_LEN))
}

/// Terminal non-delivery for a row nobody has claimed (par-mesh's gone-session
/// sweep). Exact one-field shape, and no transition starts from `expired`.
fn allow_expired(previous: &Value, fields: &Map<String, Value>) -> bool {
    text(previous, "state") == Some("queued") && fields.len() == 1
}

/// Redelivery revert: a channel push failure un-claims a row it delivered on
/// this host so the drain surfaces can re-deliver it. Exact reset shape only —
/// a caller can requeue a delivered row, never an acked one, and cannot smuggle
/// any other field into the transition.
fn allow_queued(previous: &Value, fields: &Map<String, Value>) -> bool {
    text(previous, "state") == Some("delivered")
        && fields.len() == 2
        && fields.get("delivered_ms").and_then(Value::as_f64) == Some(0.0)
}

fn positive(value: Option<&Value>) -> bool {
    value
        .and_then(Value::as_f64)
        .is_some_and(|n| n.is_finite() && n > 0.0)
}

/// Shared accumulator uses absolute `start + binds.len()` placeholders. Routing
/// grammar is ASCII and anchored identically to `address`; malformed rows fail closed.
pub fn sql_visibility(
    table: &str,
    ctx: &PrincipalCtx,
    start: usize,
    binds: &mut Vec<EqBind>,
) -> Result<Option<String>, RtDbError> {
    document_table(ctx, table)?;
    let Some(HostCapability::ParMeshV1 { host }) = &ctx.host_capability else {
        return Ok(None);
    };
    if table == "agents" {
        return Ok(None);
    }
    let ph = start + binds.len();
    binds.push(EqBind::Text(host.clone()));
    let component = "[a-z0-9][a-z0-9_-]{0,31}";
    let concrete = format!("^{component}@{component}:{component}$");
    let to = format!("^({component}|\\*)@{component}:{component}$");
    Ok(Some(format!(
        "(jsonb_typeof(doc->'from_addr') = 'string' AND jsonb_typeof(doc->'target') = 'string' AND jsonb_typeof(doc->'to_addr') = 'string' AND jsonb_typeof(doc->'host') = 'string' AND doc->>'from_addr' ~ '{concrete}' AND doc->>'target' ~ '{concrete}' AND doc->>'to_addr' ~ '{to}' AND doc->>'host' = split_part(split_part(doc->>'target', '@', 2), ':', 1) AND split_part(doc->>'to_addr', '@', 2) = split_part(doc->>'target', '@', 2) AND (split_part(doc->>'to_addr', '@', 1) = '*' OR split_part(doc->>'to_addr', '@', 1) = split_part(doc->>'target', '@', 1)) AND (doc->>'host' = ${ph} OR split_part(split_part(doc->>'from_addr', '@', 2), ':', 1) = ${ph}))"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn computed_receipt_cannot_override_requested_transition() {
        let mut ctx = PrincipalCtx::bypass();
        ctx.host_capability = Some(HostCapability::ParMeshV1 {
            host: "receiver".into(),
        });
        let previous = json!({"from_addr":"sender@sender:mesh","target":"worker@receiver:mesh","to_addr":"*@receiver:mesh","host":"receiver","state":"queued","delivered_ms":0});
        let fields = json!({"state":"delivered","delivered_ms":2});
        let mut candidate = previous.as_object().unwrap().clone();
        candidate.extend(fields.as_object().unwrap().clone());
        assert!(
            patch(
                &ctx,
                "messages",
                &previous,
                &candidate,
                fields.as_object().unwrap()
            )
            .is_ok()
        );
        candidate.insert("state".into(), json!("queued"));
        assert!(
            patch(
                &ctx,
                "messages",
                &previous,
                &candidate,
                fields.as_object().unwrap()
            )
            .is_err()
        );
    }

    fn message_ctx() -> PrincipalCtx {
        let mut ctx = PrincipalCtx::bypass();
        ctx.host_capability = Some(HostCapability::ParMeshV1 {
            host: "receiver".into(),
        });
        ctx
    }

    fn try_message_patch(previous: &Value, fields: Value) -> Result<(), RtDbError> {
        let mut candidate = previous.as_object().unwrap().clone();
        candidate.extend(fields.as_object().unwrap().clone());
        patch(
            &message_ctx(),
            "messages",
            previous,
            &candidate,
            fields.as_object().unwrap(),
        )
    }

    fn queued_message(extra: &str) -> Value {
        let mut doc = json!({"from_addr":"sender@sender:mesh","target":"worker@receiver:mesh","to_addr":"*@receiver:mesh","host":"receiver","state":"queued","delivered_ms":0,"acked_ms":0,"ack_note":""});
        if !extra.is_empty() {
            doc.as_object_mut()
                .unwrap()
                .insert("claim_id".into(), json!(extra));
        }
        doc
    }

    #[test]
    fn delivered_transition_accepts_optional_string_claim_id() {
        // Legacy two-field shape still admitted, with and without a stored
        // claim_id key.
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"delivered","delivered_ms":2})
            )
            .is_ok()
        );
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"delivered","delivered_ms":2,"claim_id":"claim-1"})
            )
            .is_ok()
        );
        // A doc stored with claim_id already present overwrites in place.
        assert!(
            try_message_patch(
                &queued_message("seed"),
                json!({"state":"delivered","delivered_ms":2,"claim_id":"claim-1"})
            )
            .is_ok()
        );
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"delivered","delivered_ms":2,"claim_id":7})
            )
            .is_err()
        );
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"delivered","delivered_ms":2,"claim_id":null})
            )
            .is_err()
        );
        // SEC-004: the stamp is length-capped at the policy layer — at the
        // cap passes, one past it fails closed like a non-string value.
        let at_cap = "x".repeat(MAX_STAMP_LEN);
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"delivered","delivered_ms":2,"claim_id":at_cap})
            )
            .is_ok()
        );
        let over_cap = "x".repeat(MAX_STAMP_LEN + 1);
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"delivered","delivered_ms":2,"claim_id":over_cap})
            )
            .is_err()
        );
    }

    #[test]
    fn acked_transition_caps_ack_note_length() {
        // Same unbounded-string class as claim_id (SEC-004): at the cap
        // passes, one past it fails closed like a non-string value.
        let mut delivered = queued_message("");
        delivered["state"] = json!("delivered");
        delivered["delivered_ms"] = json!(2);
        let at_cap = "y".repeat(MAX_STAMP_LEN);
        assert!(
            try_message_patch(
                &delivered,
                json!({"state":"acked","acked_ms":3,"ack_note":at_cap})
            )
            .is_ok()
        );
        let over_cap = "y".repeat(MAX_STAMP_LEN + 1);
        assert!(
            try_message_patch(
                &delivered,
                json!({"state":"acked","acked_ms":3,"ack_note":over_cap})
            )
            .is_err()
        );
    }

    #[test]
    fn delivered_transition_rejects_any_other_third_field() {
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"delivered","delivered_ms":2,"ack_note":"x"})
            )
            .is_err()
        );
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"delivered","delivered_ms":2,"claim_id":"c","ack_note":"x"})
            )
            .is_err()
        );
        assert!(try_message_patch(&queued_message(""), json!({"state":"delivered"})).is_err());
    }

    #[test]
    fn acked_transition_shape_is_unchanged() {
        let mut delivered = queued_message("");
        delivered["state"] = json!("delivered");
        delivered["delivered_ms"] = json!(2);
        let fields = json!({"state":"acked","acked_ms":3,"ack_note":"done"});
        assert!(try_message_patch(&delivered, fields).is_ok());
        // claim_id does not widen the acked shape (a stored claim survives
        // the ack untouched — patches only rewrite named fields).
        delivered
            .as_object_mut()
            .unwrap()
            .insert("claim_id".into(), json!("claim-1"));
        assert!(
            try_message_patch(
                &delivered,
                json!({"state":"acked","acked_ms":3,"ack_note":"done"})
            )
            .is_ok()
        );
        assert!(
            try_message_patch(
                &delivered,
                json!({"state":"acked","acked_ms":3,"ack_note":"done","claim_id":"c"})
            )
            .is_err()
        );
    }

    fn delivered_message(extra: &str) -> Value {
        let mut doc = queued_message("");
        doc["state"] = json!("delivered");
        doc["delivered_ms"] = json!(2);
        if !extra.is_empty() {
            doc.as_object_mut()
                .unwrap()
                .insert("claim_id".into(), json!(extra));
        }
        doc
    }

    #[test]
    fn delivered_to_queued_revert_admits_exact_reset_shape() {
        // The channel push-failure redelivery revert, with and without a
        // stored claim (a stamped claim survives the revert untouched —
        // patches only rewrite named fields).
        assert!(
            try_message_patch(
                &delivered_message(""),
                json!({"state":"queued","delivered_ms":0})
            )
            .is_ok()
        );
        assert!(
            try_message_patch(
                &delivered_message("claim-1"),
                json!({"state":"queued","delivered_ms":0})
            )
            .is_ok()
        );
        // Any other shape stays denied: reverting a queued or acked row,
        // re-queuing with a non-zero delivered_ms, or smuggling a third
        // field into the transition.
        assert!(
            try_message_patch(
                &queued_message(""),
                json!({"state":"queued","delivered_ms":0})
            )
            .is_err()
        );
        assert!(
            try_message_patch(
                &delivered_message(""),
                json!({"state":"acked","acked_ms":3,"ack_note":"n"})
            )
            .is_ok()
        );
        let mut acked = delivered_message("");
        acked["state"] = json!("acked");
        assert!(try_message_patch(&acked, json!({"state":"queued","delivered_ms":0})).is_err());
        assert!(
            try_message_patch(
                &delivered_message(""),
                json!({"state":"queued","delivered_ms":5})
            )
            .is_err()
        );
        assert!(
            try_message_patch(
                &delivered_message(""),
                json!({"state":"queued","delivered_ms":0,"claim_id":"c"})
            )
            .is_err()
        );
    }

    fn expired_message() -> Value {
        let mut doc = queued_message("");
        doc["state"] = json!("expired");
        doc
    }

    #[test]
    fn queued_to_expired_admits_only_the_one_field_shape() {
        // par-mesh's gone-session sweep marks an unclaimed row for a target
        // whose session is gone, with and without a stored claim.
        assert!(try_message_patch(&queued_message(""), json!({"state":"expired"})).is_ok());
        assert!(try_message_patch(&queued_message("claim-1"), json!({"state":"expired"})).is_ok());
        // Only a row nobody has claimed can expire.
        assert!(try_message_patch(&delivered_message(""), json!({"state":"expired"})).is_err());
        let mut acked = delivered_message("");
        acked["state"] = json!("acked");
        assert!(try_message_patch(&acked, json!({"state":"expired"})).is_err());
        // No other field rides along.
        for fields in [
            json!({"state":"expired","delivered_ms":0}),
            json!({"state":"expired","ack_note":"x"}),
            json!({"state":"expired","claim_id":"c"}),
        ] {
            assert!(try_message_patch(&queued_message(""), fields).is_err());
        }
    }

    #[test]
    fn expired_is_terminal() {
        for fields in [
            json!({"state":"delivered","delivered_ms":2}),
            json!({"state":"acked","acked_ms":3,"ack_note":"late"}),
            json!({"state":"queued","delivered_ms":0}),
            json!({"state":"expired"}),
        ] {
            let result = try_message_patch(&expired_message(), fields.clone());
            assert!(result.is_err(), "{fields}");
        }
    }

    #[test]
    fn only_the_recipient_host_may_expire() {
        let mut ctx = PrincipalCtx::bypass();
        ctx.host_capability = Some(HostCapability::ParMeshV1 {
            host: "sender".into(),
        });
        let previous = queued_message("");
        let fields = json!({"state":"expired"});
        let mut candidate = previous.as_object().unwrap().clone();
        candidate.extend(fields.as_object().unwrap().clone());
        assert!(
            patch(
                &ctx,
                "messages",
                &previous,
                &candidate,
                fields.as_object().unwrap()
            )
            .is_err()
        );
    }

    /// The refusal is all a client that presented the wrong credential sees
    /// (an ambient `RTDB_TOKEN` from another tool's dotenv), so it must name
    /// the capability and the surface this one is limited to.
    #[test]
    fn refusals_name_the_capability_and_the_surface_it_limits() {
        let ctx = message_ctx();
        let lead = "operation is not permitted by host capability parMeshV1 (host \"receiver\"): ";
        let documents = "this token may only read and write the agents and messages tables";
        for (result, permitted) in [
            (document_table(&ctx, "t_items"), documents),
            (non_document(&ctx), documents),
            (
                operation(
                    &ctx,
                    &Step::Replace {
                        table: "messages".into(),
                        id: "m1".into(),
                        doc: Map::new(),
                    },
                ),
                "this token may only insert and patch the agents and messages tables",
            ),
            (
                insert(
                    &ctx,
                    "agents",
                    json!({"addr":"worker@sender:mesh"}).as_object().unwrap(),
                ),
                "this token may only insert agent records for its own host and the queued messages it sends",
            ),
            (
                try_message_patch(
                    &queued_message(""),
                    json!({"state":"delivered","delivered_ms":0}),
                ),
                "this token may only patch agent records that belong to its own host and the delivery state of messages addressed to it",
            ),
        ] {
            let message = result.unwrap_err().message;
            assert!(message.starts_with(lead), "{message}");
            assert!(message.ends_with(permitted), "{message}");
        }
    }
}
