//! In-memory `ValueExpr` interpreter (ENH-028) — the engine's per-write
//! counterpart of the server's `eval_value_expr` (`server/src/value_expr.rs`).
//!
//! Field reads are text extraction (mirroring `doc->>'field'`), arithmetic is
//! IEEE doubles with SQL-NULL propagation, and a non-finite result is an
//! error. `Case` predicates reuse the query path's [`eval_filter_expr`];
//! push validation rejects principal markers inside computed expressions, so
//! there is no principal ctx to thread (the server's bypass ctx is
//! semantically irrelevant for the same reason). [`stamp_computed`] wraps the
//! interpreter for the write choke points.

use super::*;
use crate::value_expr::{CaseWhen, Cast, ValueExpr};

/// Evaluates `ve` over `doc` — a port of server
/// `value_expr::eval_value_expr` per the computed-fields plan's interpreter
/// semantics table. `now_ms` feeds [`ValueExpr::Now`]; `fields` is the table's
/// declared field map, used only by `Case` branch predicates. Returns the JSON
/// result or a `BAD_REQUEST` error (cast failures, division by zero,
/// non-finite arithmetic) — the caller (`stamp_computed`) names the computed
/// field.
///
/// QA-002: mirrors the server's decomposition exactly — one dispatch arm per
/// grammar node into per-operator handlers with the same names and order
/// (`eval_node`/`eval_field`/`eval_concat`/`eval_arithmetic`/…), so the two
/// copies stay structurally comparable.
pub fn eval_value_expr(
    ve: &ValueExpr,
    doc: &Map<String, Value>,
    now_ms: i64,
    fields: &BTreeMap<String, FieldType>,
) -> Result<Value, RtDbError> {
    let cx = EvalCtx {
        doc,
        now_ms,
        fields,
    };
    eval_node(ve, &cx)
}

/// The operand environment threaded through the per-operator handlers — the
/// inputs of `eval_value_expr` bundled so each handler receives one context
/// instead of re-passing the world (the server's `EvalCtx` carries its
/// `PrincipalCtx` here in the `fields` slot: each engine threads exactly what
/// its `Case` predicate evaluator needs).
struct EvalCtx<'a> {
    doc: &'a Map<String, Value>,
    now_ms: i64,
    fields: &'a BTreeMap<String, FieldType>,
}

/// One grammar node → one handler. Every arm is a single call, mirroring the
/// server's dispatch table over `ValueExpr`.
fn eval_node(ve: &ValueExpr, cx: &EvalCtx) -> Result<Value, RtDbError> {
    match ve {
        ValueExpr::Field { field } => Ok(eval_field(field, cx.doc)),
        ValueExpr::Literal { value } => Ok(value.clone()),
        ValueExpr::Concat { parts } => eval_concat(parts, cx),
        ValueExpr::Add { left, right } => eval_arithmetic(ArithOp::Add, left, right, cx),
        ValueExpr::Sub { left, right } => eval_arithmetic(ArithOp::Sub, left, right, cx),
        ValueExpr::Mul { left, right } => eval_arithmetic(ArithOp::Mul, left, right, cx),
        ValueExpr::Div { left, right } => eval_arithmetic(ArithOp::Div, left, right, cx),
        ValueExpr::Coalesce { parts } => eval_coalesce(parts, cx),
        ValueExpr::Lower { value } => eval_text_transform(value, cx, |text| text.to_lowercase()),
        ValueExpr::Upper { value } => eval_text_transform(value, cx, |text| text.to_uppercase()),
        ValueExpr::Trim { value } => {
            // Spaces only — Postgres btrim's default, not Unicode
            // whitespace: a leading tab survives.
            eval_text_transform(value, cx, |text| text.trim_matches(' ').to_string())
        }
        ValueExpr::Cast { value, to } => eval_cast(value, to, cx),
        ValueExpr::Now => Ok(Value::from(cx.now_ms)),
        ValueExpr::Case { whens, otherwise } => eval_case(whens, otherwise, cx),
    }
}

/// `Field` — text extraction from the doc (`doc->>'field'` semantics): an
/// absent or JSON-null field is SQL NULL, everything else its text form.
fn eval_field(field: &str, doc: &Map<String, Value>) -> Value {
    let stored = doc.get(field).cloned().map(|mut value| {
        par_rt_db_core::engine::to_stored_form(&mut value);
        value
    });
    match stored.as_ref().and_then(to_text) {
        Some(text) => Value::String(text),
        None => Value::Null,
    }
}

/// `Concat` — Postgres `concat()` semantics: null parts are skipped rather
/// than nulling the result (`to_text` is `None` exactly for nulls).
fn eval_concat(parts: &[ValueExpr], cx: &EvalCtx) -> Result<Value, RtDbError> {
    let mut out = String::new();
    for p in parts {
        if let Some(text) = to_text(&eval_node(p, cx)?) {
            out.push_str(&text);
        }
    }
    Ok(Value::String(out))
}

/// The four arithmetic operators, carried as data so the handler does not
/// re-match the grammar node.
#[derive(Clone, Copy, PartialEq)]
enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
}

/// `Add`/`Sub`/`Mul`/`Div` — IEEE doubles with SQL-NULL propagation; a
/// non-finite result is an error (`finite_number`).
fn eval_arithmetic(
    op: ArithOp,
    left: &ValueExpr,
    right: &ValueExpr,
    cx: &EvalCtx,
) -> Result<Value, RtDbError> {
    let l = to_numeric(&eval_node(left, cx)?)?;
    let r = to_numeric(&eval_node(right, cx)?)?;
    let (Some(l), Some(r)) = (l, r) else {
        // Either operand SQL-NULL → NULL; propagation precedes the
        // zero-divisor and finiteness checks (null / 0 is null).
        return Ok(Value::Null);
    };
    // `r == 0.0` is true for -0.0 too (IEEE equality), so both zero
    // spellings are the same divisor error.
    if op == ArithOp::Div && r == 0.0 {
        return Err(RtDbError::new(
            ErrorCode::BadRequest,
            "division by zero".to_string(),
        ));
    }
    let x = match op {
        ArithOp::Add => l + r,
        ArithOp::Sub => l - r,
        ArithOp::Mul => l * r,
        ArithOp::Div => l / r,
    };
    finite_number(x)
}

/// `Coalesce` — the first non-null part, else SQL NULL.
fn eval_coalesce(parts: &[ValueExpr], cx: &EvalCtx) -> Result<Value, RtDbError> {
    for p in parts {
        let v = eval_node(p, cx)?;
        if !v.is_null() {
            return Ok(v);
        }
    }
    Ok(Value::Null)
}

/// `Lower`/`Upper`/`Trim` share one shape: evaluate the operand, take its
/// text form, apply the transform. A null operand stays SQL NULL.
fn eval_text_transform(
    operand: &ValueExpr,
    cx: &EvalCtx,
    transform: impl Fn(&str) -> String,
) -> Result<Value, RtDbError> {
    Ok(match to_text(&eval_node(operand, cx)?) {
        Some(text) => Value::String(transform(&text)),
        None => Value::Null,
    })
}

/// `Cast` — per-target dispatch to the coercion helpers below.
fn eval_cast(value: &ValueExpr, to: &Cast, cx: &EvalCtx) -> Result<Value, RtDbError> {
    let v = eval_node(value, cx)?;
    match to {
        Cast::ToString => Ok(match to_text(&v) {
            Some(text) => Value::String(text),
            None => Value::Null,
        }),
        Cast::ToNumber => match to_numeric(&v)? {
            Some(x) => finite_number(x),
            None => Ok(Value::Null),
        },
        Cast::ToInt64 => cast_to_int64(&v),
        Cast::ToBoolean => cast_to_boolean(&v),
    }
}

/// `Case` — the first matching `when` branch's `then`, else `otherwise`.
fn eval_case(whens: &[CaseWhen], otherwise: &ValueExpr, cx: &EvalCtx) -> Result<Value, RtDbError> {
    // eval_filter_expr takes a whole-document Value; the clone is paid
    // only on the Case arm — the no-Case hot path never builds one.
    let doc_value = Value::Object(cx.doc.clone());
    for cw in whens {
        if eval_filter_expr(&cw.when, &doc_value, cx.fields) {
            return eval_node(&cw.then, cx);
        }
    }
    eval_node(otherwise, cx)
}

/// Stamps the table's computed fields (ENH-028): every `computed` entry is
/// re-evaluated against the final doc and stored — a null result REMOVES the
/// key (an unset optional field is an absent key, `strip_unset_optionals`'
/// shape convention) and a non-null result overwrites whatever is there (the
/// ownerField authority model: client-supplied values never survive). An
/// evaluation error fails the whole write as `BAD_REQUEST`, naming the field.
/// Mirrors server `txn::stamp_computed` and runs at the same choke points:
/// last in the insert/replace stamp chain and inside `apply_patch` (so patch,
/// upsert's update branch, patchByQuery, and cascade setNull are all covered),
/// always before `validate_doc`. An integral result on an `Int64`-declared
/// field is normalized to its decimal-string wire form before storing
/// (RT-164).
pub fn stamp_computed(
    table_def: &TableDef,
    mut doc: Map<String, Value>,
    now: i64,
) -> Result<Map<String, Value>, RtDbError> {
    for (name, expr) in &table_def.computed {
        let value = eval_value_expr(expr, &doc, now, &table_def.fields).map_err(|e| {
            RtDbError::new(
                ErrorCode::BadRequest,
                format!("computed field '{name}': {}", e.message),
            )
        })?;
        if value.is_null() {
            doc.remove(name);
        } else {
            let stored = match table_def.fields.get(name) {
                Some(ty) => normalize_computed_value(ty, value),
                None => value,
            };
            doc.insert(name.clone(), stored);
        }
    }
    Ok(doc)
}

/// Normalizes a computed result to its field's wire form before it is stored:
/// the value interpreter yields JSON numbers, but an `Int64`-declared field
/// stores the canonical decimal STRING, and `validate_doc` runs immediately
/// after stamping — so a `Cast::ToInt64` result would otherwise fail every
/// write. Only fields DECLARED `Int64` (through `Optional`) are rewritten;
/// `Number` fields keep their numeric value. `is_i64` is false for
/// float-backed numbers, so fractional results (and integral arithmetic,
/// which serde_json backs as f64) pass through — the server's
/// `txn::normalize_computed_value` port (RT-164).
fn normalize_computed_value(ty: &FieldType, value: Value) -> Value {
    if !value.is_i64() {
        return value;
    }
    let mut base = ty;
    while let FieldType::Optional { inner } = base {
        base = inner;
    }
    if let (FieldType::Int64, Some(i)) = (base, value.as_i64()) {
        Value::String(i.to_string())
    } else {
        value
    }
}

/// JSON value → text, mirroring the SQL `doc->>'field'` extraction the server
/// compiles to. `None` means SQL NULL (JSON `null`) — only `Value::Null` maps
/// to `None`. Numbers use their JSON number text form; objects/arrays use
/// compact JSON text (`{"a":1}` — the convention the semantics table pins for
/// all five implementations).
fn to_text(v: &Value) -> Option<String> {
    match v {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        other => serde_json::to_string(other).ok(),
    }
}

/// JSON value → f64 for the arithmetic nodes. `Ok(None)` means SQL NULL (JSON
/// `null` — propagation, not an error). Numbers yield their f64; strings are
/// trimmed and strictly parsed (the whole string must be the number);
/// bool/object/array are type errors.
fn to_numeric(v: &Value) -> Result<Option<f64>, RtDbError> {
    match v {
        Value::Null => Ok(None),
        Value::Number(n) => n
            .as_f64()
            .map(Some)
            .ok_or_else(|| RtDbError::new(ErrorCode::BadRequest, "cannot cast to number")),
        Value::String(s) => s.trim().parse::<f64>().map(Some).map_err(|_| {
            RtDbError::new(
                ErrorCode::BadRequest,
                format!("cannot cast {s:?} to number"),
            )
        }),
        Value::Bool(_) | Value::Object(_) | Value::Array(_) => Err(RtDbError::new(
            ErrorCode::BadRequest,
            "cannot cast to number".to_string(),
        )),
    }
}

/// IEEE double → JSON number. `Number::from_f64` is `None` exactly for
/// non-finite results (NaN, ±inf — overflow-shaped arithmetic), which the
/// semantics table makes an error rather than a stored value.
fn finite_number(x: f64) -> Result<Value, RtDbError> {
    serde_json::Number::from_f64(x)
        .map(Value::Number)
        .ok_or_else(|| {
            RtDbError::new(
                ErrorCode::BadRequest,
                "numeric result is not finite".to_string(),
            )
        })
}

/// `Cast:ToInt64` — a Number must be integral per `as_i64` (a float payload
/// like `3.0` is not), a String is trimmed and strictly parsed. The result is
/// a JSON number; the int64 *string* wire convention applies only to stored
/// int64 fields (the plan's "Int64 note").
fn cast_to_int64(v: &Value) -> Result<Value, RtDbError> {
    match v {
        Value::Null => Ok(Value::Null),
        Value::Number(n) => n.as_i64().map(Value::from).ok_or_else(|| {
            RtDbError::new(ErrorCode::BadRequest, format!("cannot cast {n} to int64"))
        }),
        Value::String(s) => s.trim().parse::<i64>().map(Value::from).map_err(|_| {
            RtDbError::new(ErrorCode::BadRequest, format!("cannot cast {s:?} to int64"))
        }),
        Value::Bool(_) | Value::Object(_) | Value::Array(_) => Err(RtDbError::new(
            ErrorCode::BadRequest,
            "cannot cast to int64".to_string(),
        )),
    }
}

/// `Cast::ToBoolean` — bools pass through; numbers accept exactly `1`/`0`
/// (numeric equality, so `1.0`/`0.0` agree with the JS/Python engines);
/// strings match case-insensitively against Postgres's boolean literal set.
fn cast_to_boolean(v: &Value) -> Result<Value, RtDbError> {
    const TRUE_WORDS: [&str; 5] = ["true", "t", "yes", "on", "1"];
    const FALSE_WORDS: [&str; 5] = ["false", "f", "no", "off", "0"];
    match v {
        Value::Null => Ok(Value::Null),
        Value::Bool(b) => Ok(Value::Bool(*b)),
        Value::Number(n) => match n.as_f64() {
            Some(1.0) => Ok(Value::Bool(true)),
            Some(0.0) => Ok(Value::Bool(false)),
            _ => Err(RtDbError::new(
                ErrorCode::BadRequest,
                format!("cannot cast {n} to boolean"),
            )),
        },
        Value::String(s) => {
            if TRUE_WORDS.iter().any(|w| s.eq_ignore_ascii_case(w)) {
                Ok(Value::Bool(true))
            } else if FALSE_WORDS.iter().any(|w| s.eq_ignore_ascii_case(w)) {
                Ok(Value::Bool(false))
            } else {
                Err(RtDbError::new(
                    ErrorCode::BadRequest,
                    format!("cannot cast {s:?} to boolean"),
                ))
            }
        }
        Value::Object(_) | Value::Array(_) => Err(RtDbError::new(
            ErrorCode::BadRequest,
            "cannot cast to boolean".to_string(),
        )),
    }
}
