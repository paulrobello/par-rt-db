//! The closed `ValueExpr` grammar — the typed, injection-safe expression
//! language shared by migrate's `Directive::EvalExpr` backfill (ENH-020) and
//! computed fields (ENH-028). One wire shape, two executions: the SQL compiler
//! (`compile_value_expr`) for the one-shot migrate UPDATE, and the in-memory
//! interpreter (`eval_value_expr`) for per-write stamping. The interpreter's
//! semantics are pinned by the computed-fields plan's "ValueExpr interpreter
//! semantics" table, which is authoritative for this server and all four
//! client engines.
use crate::auth::PrincipalCtx;
use crate::error::RtDbError;
use crate::migrate::MigrateBind;
use crate::schema::TableDef;

/// The closed `ValueExpr` grammar and its `Cast`/`CaseWhen` companions,
/// defined once in `par-rt-db-core` (ARC-004) and re-exported here at their
/// historical paths. `ValueExpr`'s builder constructors live with the type.
pub use par_rt_db_core::wire::{CaseWhen, Cast, ValueExpr};

/// Compiles a `ValueExpr` into a SQL fragment plus its typed binds, with `$n`
/// placeholders numbered from 1-based `start_pos`. Every `Literal` emits one
/// bind (as jsonb); every `Field` inlines `doc->'field'` (the field name is
/// schema-validated by `validate_value_expr_fields` and a safe jsonb key). The
/// result is intended for `to_jsonb((<expr>))`, so each branch yields a value
/// compatible with jsonb coercion. `Case` branches reuse the read path's
/// `query::compile_filter` for their predicates — no forked compiler, so the
/// SEC-117 three-valued-logic guards (COALESCE-wrapped negation, etc.) apply.
/// There is no raw-SQL node — the grammar is closed, which is the SEC-107
/// boundary.
pub(crate) fn compile_value_expr(
    ve: &ValueExpr,
    table: &TableDef,
    start_pos: usize,
    binds: &mut Vec<MigrateBind>,
) -> Result<String, RtDbError> {
    Ok(match ve {
        ValueExpr::Field { field } => {
            // Text extraction — the expr result feeds `to_jsonb((EXPR))`, so a
            // field yields text (mirrors the legacy `doc->>'field'` reads). The
            // field name is schema-validated by `validate_value_expr_fields`.
            format!("doc->>'{field}'")
        }
        ValueExpr::Literal { value } => {
            // Placeholder numbering is `start_pos + binds.len()` — `start_pos`
            // is the base for THIS compilation, and `binds.len()` is the offset
            // accumulated by earlier siblings (the vec is shared across the
            // recursion, mirroring `compile_filter_node`). Recursive calls pass
            // `start_pos` unchanged so the offset is not double-counted.
            let ph = start_pos + binds.len();
            match value {
                serde_json::Value::String(s) => {
                    binds.push(MigrateBind::Text(s.clone()));
                    format!("${ph}::text")
                }
                serde_json::Value::Number(n) => {
                    // Bound as text: float8 to numeric keeps only 15 digits.
                    let stored = par_rt_db_core::engine::stored_number(n);
                    binds.push(MigrateBind::Text(stored.to_string()));
                    format!("(${ph}::text)::numeric")
                }
                serde_json::Value::Bool(b) => {
                    binds.push(MigrateBind::Bool(*b));
                    format!("${ph}::boolean")
                }
                serde_json::Value::Null => "NULL".to_string(),
                other => {
                    binds.push(MigrateBind::Json(other.clone()));
                    format!("${ph}::jsonb")
                }
            }
        }
        ValueExpr::Concat { parts } => {
            let compiled: Vec<String> = parts
                .iter()
                .map(|p| {
                    // `::text` writes a boolean as `eval_concat` does;
                    // `concat` alone would write `t`/`f`.
                    compile_value_expr(p, table, start_pos, binds)
                        .map(|sql| format!("({sql})::text"))
                })
                .collect::<Result<_, _>>()?;
            // VARIADIC: a function takes at most 100 arguments.
            format!("concat(VARIADIC ARRAY[{}]::text[])", compiled.join(", "))
        }
        ValueExpr::Add { left, right }
        | ValueExpr::Sub { left, right }
        | ValueExpr::Mul { left, right }
        | ValueExpr::Div { left, right } => {
            let op = match ve {
                ValueExpr::Add { .. } => "+",
                ValueExpr::Sub { .. } => "-",
                ValueExpr::Mul { .. } => "*",
                ValueExpr::Div { .. } => "/",
                _ => unreachable!(),
            };
            let l = compile_value_expr(left, table, start_pos, binds)?;
            let r = compile_value_expr(right, table, start_pos, binds)?;
            format!("(({})::numeric {op} ({})::numeric)::numeric", l, r)
        }
        ValueExpr::Coalesce { parts } => {
            let compiled: Vec<String> = parts
                .iter()
                .map(|p| compile_value_expr(p, table, start_pos, binds))
                .collect::<Result<_, _>>()?;
            format!("COALESCE({})", compiled.join(", "))
        }
        ValueExpr::Lower { value } => {
            format!(
                "lower(({})::text)",
                compile_value_expr(value, table, start_pos, binds)?
            )
        }
        ValueExpr::Upper { value } => {
            format!(
                "upper(({})::text)",
                compile_value_expr(value, table, start_pos, binds)?
            )
        }
        ValueExpr::Trim { value } => {
            format!(
                "btrim(({})::text)",
                compile_value_expr(value, table, start_pos, binds)?
            )
        }
        ValueExpr::Cast { value, to } => {
            let cast_sql = match to {
                Cast::ToString => "::text",
                Cast::ToNumber => "::numeric",
                Cast::ToInt64 => "::bigint",
                Cast::ToBoolean => "::boolean",
            };
            format!(
                "({}){}",
                compile_value_expr(value, table, start_pos, binds)?,
                cast_sql
            )
        }
        // Epoch-ms, matching the interpreter's `now_ms` — a bare `now()`
        // here would yield a timestamptz that `to_jsonb` renders as an ISO
        // string, desynchronizing the one-shot path from per-write stamping.
        ValueExpr::Now => "((extract(epoch from now()) * 1000)::bigint)".to_string(),
        ValueExpr::Case { whens, otherwise } => {
            let mut fragments: Vec<String> = Vec::with_capacity(whens.len() + 1);
            for cw in whens {
                // Compile the predicate from the current tail (`start_pos +
                // binds.len()`), then push its binds before compiling `then` so
                // the then-expression numbers after them. `start_pos` is passed
                // unchanged to the recursive `then`/`otherwise` calls — the
                // shared `binds.len()` tracks the running offset.
                let cur = start_pos + binds.len();
                let (cond_sql, cond_binds) =
                    crate::query::compile_filter(&cw.when, table, cur, false)?;
                binds.extend(cond_binds.into_iter().map(Into::into));
                let then_sql = compile_value_expr(&cw.then, table, start_pos, binds)?;
                fragments.push(format!("WHEN {cond_sql} THEN {then_sql}"));
            }
            let else_sql = compile_value_expr(otherwise, table, start_pos, binds)?;
            fragments.push(format!("ELSE {else_sql}"));
            format!("CASE {} END", fragments.join(" "))
        }
    })
}

/// In-memory interpreter for `ValueExpr` — the per-write counterpart of
/// `compile_value_expr`'s SQL, used by computed-field stamping. Field reads are
/// text extraction (mirroring `doc->>'field'`), arithmetic is IEEE doubles
/// with SQL-NULL propagation, and a non-finite result is an error. `Case`
/// predicates reuse `dsl::filter_matches`; `ctx` exists for that arm only, and
/// push validation rejects principal markers inside computed exprs, so a
/// bypass ctx is semantically equivalent.
///
/// QA-002: dispatch is one arm per grammar node into small per-operator
/// handlers below, so the interpreter reads as a table of the grammar instead
/// of one deeply nested function. The client engines mirror this shape
/// (rust-client `in_memory::value_expr` first) — keep the handler names and
/// order aligned across copies.
pub fn eval_value_expr(
    ve: &ValueExpr,
    doc: &serde_json::Map<String, serde_json::Value>,
    now_ms: i64,
    ctx: &PrincipalCtx,
    table: &TableDef,
) -> Result<serde_json::Value, RtDbError> {
    let cx = EvalCtx {
        doc,
        table,
        now_ms,
        principal: ctx,
    };
    eval_node(ve, &cx)
}

/// The operand environment threaded through the per-operator handlers — the
/// inputs of `eval_value_expr` bundled so each handler receives one context
/// instead of re-passing the world.
struct EvalCtx<'a> {
    doc: &'a serde_json::Map<String, serde_json::Value>,
    now_ms: i64,
    principal: &'a PrincipalCtx,
    table: &'a TableDef,
}

/// One grammar node → one handler. Every arm is a single call, keeping the
/// interpreter a dispatch table over `ValueExpr`.
fn eval_node(ve: &ValueExpr, cx: &EvalCtx) -> Result<serde_json::Value, RtDbError> {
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
            // Spaces only — Postgres btrim's default, not Unicode whitespace:
            // a leading tab survives.
            eval_text_transform(value, cx, |text| text.trim_matches(' ').to_string())
        }
        ValueExpr::Cast { value, to } => eval_cast(value, to, cx),
        ValueExpr::Now => Ok(serde_json::Value::from(cx.now_ms)),
        ValueExpr::Case { whens, otherwise } => eval_case(whens, otherwise, cx),
    }
}

/// `Field` — text extraction from the doc (`doc->>'field'` semantics): an
/// absent or JSON-null field is SQL NULL, everything else its text form. A
/// number reads as jsonb returns it, so it has one text before and after storage.
fn eval_field(field: &str, doc: &serde_json::Map<String, serde_json::Value>) -> serde_json::Value {
    let stored = doc.get(field).cloned().map(|mut value| {
        par_rt_db_core::engine::to_stored_form(&mut value);
        value
    });
    match stored.as_ref().and_then(to_text) {
        Some(text) => serde_json::Value::String(text),
        None => serde_json::Value::Null,
    }
}

/// `Concat` — Postgres `concat()` semantics: null parts are skipped rather
/// than nulling the result (`to_text` is `None` exactly for nulls).
fn eval_concat(parts: &[ValueExpr], cx: &EvalCtx) -> Result<serde_json::Value, RtDbError> {
    let mut out = String::new();
    for p in parts {
        if let Some(text) = to_text(&eval_node(p, cx)?) {
            out.push_str(&text);
        }
    }
    Ok(serde_json::Value::String(out))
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
) -> Result<serde_json::Value, RtDbError> {
    let l = to_numeric(&eval_node(left, cx)?)?;
    let r = to_numeric(&eval_node(right, cx)?)?;
    let (Some(l), Some(r)) = (l, r) else {
        // Either operand SQL-NULL → NULL; propagation precedes the
        // zero-divisor and finiteness checks (null / 0 is null).
        return Ok(serde_json::Value::Null);
    };
    // `r == 0.0` is true for -0.0 too (IEEE equality), so both zero
    // spellings are the same divisor error.
    if op == ArithOp::Div && r == 0.0 {
        return Err(RtDbError::bad_request("division by zero"));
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
fn eval_coalesce(parts: &[ValueExpr], cx: &EvalCtx) -> Result<serde_json::Value, RtDbError> {
    for p in parts {
        let v = eval_node(p, cx)?;
        if !v.is_null() {
            return Ok(v);
        }
    }
    Ok(serde_json::Value::Null)
}

/// `Lower`/`Upper`/`Trim` share one shape: evaluate the operand, take its
/// text form, apply the transform. A null operand stays SQL NULL.
fn eval_text_transform(
    operand: &ValueExpr,
    cx: &EvalCtx,
    transform: impl Fn(&str) -> String,
) -> Result<serde_json::Value, RtDbError> {
    Ok(match to_text(&eval_node(operand, cx)?) {
        Some(text) => serde_json::Value::String(transform(&text)),
        None => serde_json::Value::Null,
    })
}

/// `Cast` — per-target dispatch to the coercion helpers below.
fn eval_cast(value: &ValueExpr, to: &Cast, cx: &EvalCtx) -> Result<serde_json::Value, RtDbError> {
    let v = eval_node(value, cx)?;
    match to {
        Cast::ToString => Ok(match to_text(&v) {
            Some(text) => serde_json::Value::String(text),
            None => serde_json::Value::Null,
        }),
        Cast::ToNumber => match to_numeric(&v)? {
            Some(x) => finite_number(x),
            None => Ok(serde_json::Value::Null),
        },
        Cast::ToInt64 => cast_to_int64(&v),
        Cast::ToBoolean => cast_to_boolean(&v),
    }
}

/// `Case` — the first matching `when` branch's `then`, else `otherwise`.
fn eval_case(
    whens: &[CaseWhen],
    otherwise: &ValueExpr,
    cx: &EvalCtx,
) -> Result<serde_json::Value, RtDbError> {
    // filter_matches takes a whole-document Value; the clone is paid
    // only on the Case arm — the no-Case hot path never builds one.
    let doc_value = serde_json::Value::Object(cx.doc.clone());
    for cw in whens {
        if crate::dsl::filter_matches(&doc_value, &cw.when, cx.principal, cx.table) {
            return eval_node(&cw.then, cx);
        }
    }
    eval_node(otherwise, cx)
}

/// JSON value → text, mirroring the SQL `doc->>'field'` extraction the compile
/// path emits. `None` means SQL NULL (JSON `null`) — only `Value::Null` maps to
/// `None`. Numbers use their JSON number text form; objects/arrays use compact
/// JSON text (`{"a":1}` — deliberately not Postgres's spaced jsonb text; the
/// semantics table pins this convention for all five implementations).
fn to_text(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        other => serde_json::to_string(other).ok(),
    }
}

/// JSON value → f64 for the arithmetic nodes. `Ok(None)` means SQL NULL (JSON
/// `null` — propagation, not an error). Numbers yield their f64; strings are
/// trimmed and strictly parsed (the whole string must be the number);
/// bool/object/array are type errors.
fn to_numeric(v: &serde_json::Value) -> Result<Option<f64>, RtDbError> {
    match v {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::Number(n) => n
            .as_f64()
            .map(Some)
            .ok_or_else(|| RtDbError::bad_request("cannot cast to number")),
        serde_json::Value::String(s) => s
            .trim()
            .parse::<f64>()
            .map(Some)
            .map_err(|_| RtDbError::bad_request(format!("cannot cast {s:?} to number"))),
        serde_json::Value::Bool(_) | serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
            Err(RtDbError::bad_request("cannot cast to number"))
        }
    }
}

/// IEEE double → JSON number. `Number::from_f64` is `None` exactly for
/// non-finite results (NaN, ±inf — overflow-shaped arithmetic), which the
/// semantics table makes an error rather than a stored value.
fn finite_number(x: f64) -> Result<serde_json::Value, RtDbError> {
    serde_json::Number::from_f64(x)
        .map(serde_json::Value::Number)
        .ok_or_else(|| RtDbError::bad_request("numeric result is not finite"))
}

/// `Cast:ToInt64` — a Number must be integral per `as_i64` (a float payload
/// like `3.0` is not), a String is trimmed and strictly parsed. The result is
/// a JSON number; the int64 *string* wire convention applies only to stored
/// int64 fields (the plan's "Int64 note").
fn cast_to_int64(v: &serde_json::Value) -> Result<serde_json::Value, RtDbError> {
    match v {
        serde_json::Value::Null => Ok(serde_json::Value::Null),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(serde_json::Value::from)
            .ok_or_else(|| RtDbError::bad_request(format!("cannot cast {n} to int64"))),
        serde_json::Value::String(s) => s
            .trim()
            .parse::<i64>()
            .map(serde_json::Value::from)
            .map_err(|_| RtDbError::bad_request(format!("cannot cast {s:?} to int64"))),
        serde_json::Value::Bool(_) | serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
            Err(RtDbError::bad_request("cannot cast to int64"))
        }
    }
}

/// `Cast::ToBoolean` — bools pass through; numbers accept exactly `1`/`0`
/// (numeric equality, so `1.0`/`0.0` agree with the JS/Python engines);
/// strings match case-insensitively against Postgres's boolean literal set.
fn cast_to_boolean(v: &serde_json::Value) -> Result<serde_json::Value, RtDbError> {
    const TRUE_WORDS: [&str; 5] = ["true", "t", "yes", "on", "1"];
    const FALSE_WORDS: [&str; 5] = ["false", "f", "no", "off", "0"];
    match v {
        serde_json::Value::Null => Ok(serde_json::Value::Null),
        serde_json::Value::Bool(b) => Ok(serde_json::Value::Bool(*b)),
        serde_json::Value::Number(n) => match n.as_f64() {
            Some(1.0) => Ok(serde_json::Value::Bool(true)),
            Some(0.0) => Ok(serde_json::Value::Bool(false)),
            _ => Err(RtDbError::bad_request(format!(
                "cannot cast {n} to boolean"
            ))),
        },
        serde_json::Value::String(s) => {
            if TRUE_WORDS.iter().any(|w| s.eq_ignore_ascii_case(w)) {
                Ok(serde_json::Value::Bool(true))
            } else if FALSE_WORDS.iter().any(|w| s.eq_ignore_ascii_case(w)) {
                Ok(serde_json::Value::Bool(false))
            } else {
                Err(RtDbError::bad_request(format!(
                    "cannot cast {s:?} to boolean"
                )))
            }
        }
        serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
            Err(RtDbError::bad_request("cannot cast to boolean"))
        }
    }
}

/// The field walks over the shared grammar, defined once in `par-rt-db-core`
/// (ARC-004) and re-exported here at their historical paths.
pub use par_rt_db_core::fields::{walk_filter_expr_fields, walk_value_expr_fields};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::FilterExpr;

    fn doc(pairs: &[(&str, serde_json::Value)]) -> serde_json::Map<String, serde_json::Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn eval(
        ve: &ValueExpr,
        doc: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<serde_json::Value, RtDbError> {
        // Markers are push-rejected inside computed exprs, so the bypass ctx
        // every machine-principal path uses is semantically equivalent here.
        eval_value_expr(ve, doc, 0, &PrincipalCtx::bypass(), &TableDef::default())
    }

    fn field(name: &str) -> ValueExpr {
        ValueExpr::Field { field: name.into() }
    }

    #[test]
    fn field_reads_are_text_and_absent_is_null() {
        let d = doc(&[
            ("s", serde_json::json!("x")),
            ("n", serde_json::json!(42)),
            ("f", serde_json::json!(42.5)),
            ("b", serde_json::json!(true)),
            ("o", serde_json::json!({"a": 1})),
            ("nil", serde_json::json!(null)),
        ]);
        assert_eq!(eval(&field("s"), &d).unwrap(), serde_json::json!("x"));
        assert_eq!(eval(&field("n"), &d).unwrap(), serde_json::json!("42"));
        assert_eq!(eval(&field("f"), &d).unwrap(), serde_json::json!("42.5"));
        assert_eq!(eval(&field("b"), &d).unwrap(), serde_json::json!("true"));
        assert_eq!(
            eval(&field("o"), &d).unwrap(),
            serde_json::json!("{\"a\":1}")
        );
        assert_eq!(eval(&field("nil"), &d).unwrap(), serde_json::json!(null));
        assert_eq!(
            eval(&field("missing"), &d).unwrap(),
            serde_json::json!(null)
        );
    }

    #[test]
    fn literal_passes_through() {
        for v in [
            serde_json::json!("s"),
            serde_json::json!(42),
            serde_json::json!(42.5),
            serde_json::json!(true),
            serde_json::json!({"a": [1, 2]}),
            serde_json::json!(null),
        ] {
            assert_eq!(
                eval(&ValueExpr::Literal { value: v.clone() }, &doc(&[])).unwrap(),
                v
            );
        }
    }

    #[test]
    fn concat_skips_nulls_and_casts_numbers_to_text() {
        let mut d = serde_json::Map::new();
        d.insert("first".into(), serde_json::json!("Ada"));
        d.insert("n".into(), serde_json::json!(42));
        let expr = ValueExpr::Concat {
            parts: vec![
                ValueExpr::Field {
                    field: "first".into(),
                },
                ValueExpr::Field {
                    field: "missing".into(),
                },
                ValueExpr::Field { field: "n".into() },
            ],
        };
        assert_eq!(
            eval_value_expr(&expr, &d, 0, &PrincipalCtx::bypass(), &TableDef::default()).unwrap(),
            serde_json::json!("Ada42")
        );
    }

    #[test]
    fn concat_all_null_parts_is_empty_string() {
        let expr = ValueExpr::Concat {
            parts: vec![
                field("missing"),
                ValueExpr::Literal {
                    value: serde_json::json!(null),
                },
            ],
        };
        assert_eq!(eval(&expr, &doc(&[])).unwrap(), serde_json::json!(""));
    }

    #[test]
    fn add_coerces_string_fields_to_numeric() {
        // Arithmetic runs on f64, so the result is a float JSON number (43.0,
        // not 43) — serde_json numbers are representation-sensitive.
        let d = doc(&[
            ("a", serde_json::json!("42")),
            ("b", serde_json::json!("1")),
        ]);
        let expr = ValueExpr::Add {
            left: Box::new(field("a")),
            right: Box::new(field("b")),
        };
        assert_eq!(eval(&expr, &d).unwrap(), serde_json::json!(43.0));
    }

    #[test]
    fn arithmetic_propagates_null_over_operands() {
        let missing = || field("missing");
        let one = || ValueExpr::Literal {
            value: serde_json::json!(1),
        };
        let exprs = [
            ValueExpr::Add {
                left: Box::new(missing()),
                right: Box::new(one()),
            },
            ValueExpr::Sub {
                left: Box::new(one()),
                right: Box::new(missing()),
            },
            ValueExpr::Mul {
                left: Box::new(missing()),
                right: Box::new(one()),
            },
            ValueExpr::Div {
                left: Box::new(one()),
                right: Box::new(missing()),
            },
        ];
        for e in &exprs {
            assert_eq!(eval(e, &doc(&[])).unwrap(), serde_json::json!(null));
        }
        // Null precedes the zero check: null / 0 is null, not an error.
        let null_div_zero = ValueExpr::Div {
            left: Box::new(missing()),
            right: Box::new(ValueExpr::Literal {
                value: serde_json::json!(0),
            }),
        };
        assert_eq!(
            eval(&null_div_zero, &doc(&[])).unwrap(),
            serde_json::json!(null)
        );
    }

    #[test]
    fn div_by_zero_errors() {
        let expr = ValueExpr::Div {
            left: Box::new(ValueExpr::Literal {
                value: serde_json::json!(1),
            }),
            right: Box::new(ValueExpr::Literal {
                value: serde_json::json!(0),
            }),
        };
        let err = eval(&expr, &doc(&[])).unwrap_err();
        assert_eq!(err.message, "division by zero");

        let neg_zero = ValueExpr::Div {
            left: Box::new(ValueExpr::Literal {
                value: serde_json::json!(1),
            }),
            right: Box::new(ValueExpr::Literal {
                value: serde_json::json!(-0.0),
            }),
        };
        assert_eq!(
            eval(&neg_zero, &doc(&[])).unwrap_err().message,
            "division by zero"
        );
    }

    #[test]
    fn div_non_finite_result_errors() {
        let expr = ValueExpr::Div {
            left: Box::new(ValueExpr::Literal {
                value: serde_json::json!(1e308),
            }),
            right: Box::new(ValueExpr::Literal {
                value: serde_json::json!(1e-10),
            }),
        };
        assert_eq!(
            eval(&expr, &doc(&[])).unwrap_err().message,
            "numeric result is not finite"
        );
    }

    #[test]
    fn div_happy_path_is_f64() {
        let expr = ValueExpr::Div {
            left: Box::new(ValueExpr::Literal {
                value: serde_json::json!(1),
            }),
            right: Box::new(ValueExpr::Literal {
                value: serde_json::json!(4),
            }),
        };
        assert_eq!(eval(&expr, &doc(&[])).unwrap(), serde_json::json!(0.25));
    }

    #[test]
    fn coalesce_returns_first_non_null_else_null() {
        let first_missing = ValueExpr::Coalesce {
            parts: vec![
                field("missing"),
                ValueExpr::Literal {
                    value: serde_json::json!(7),
                },
            ],
        };
        assert_eq!(
            eval(&first_missing, &doc(&[])).unwrap(),
            serde_json::json!(7)
        );

        let all_missing = ValueExpr::Coalesce {
            parts: vec![field("a"), field("b")],
        };
        assert_eq!(
            eval(&all_missing, &doc(&[])).unwrap(),
            serde_json::json!(null)
        );
    }

    #[test]
    fn lower_upper_trim() {
        let d = doc(&[
            ("mixed", serde_json::json!("MiXeD")),
            ("padded", serde_json::json!("  x  ")),
            ("tabbed", serde_json::json!("  \tx  ")),
        ]);
        let lower = ValueExpr::Lower {
            value: Box::new(field("mixed")),
        };
        assert_eq!(eval(&lower, &d).unwrap(), serde_json::json!("mixed"));
        let upper = ValueExpr::Upper {
            value: Box::new(field("mixed")),
        };
        assert_eq!(eval(&upper, &d).unwrap(), serde_json::json!("MIXED"));
        let trim = ValueExpr::Trim {
            value: Box::new(field("padded")),
        };
        assert_eq!(eval(&trim, &d).unwrap(), serde_json::json!("x"));
        // Spaces only — the tab survives btrim's default.
        let tabbed = ValueExpr::Trim {
            value: Box::new(field("tabbed")),
        };
        assert_eq!(eval(&tabbed, &d).unwrap(), serde_json::json!("\tx"));
        let lower_null = ValueExpr::Lower {
            value: Box::new(field("missing")),
        };
        assert_eq!(eval(&lower_null, &d).unwrap(), serde_json::json!(null));
    }

    #[test]
    fn cast_to_string_uses_text_extraction() {
        let d = doc(&[
            ("n", serde_json::json!(42)),
            ("o", serde_json::json!({"a": 1})),
        ]);
        let num = ValueExpr::Cast {
            value: Box::new(field("n")),
            to: Cast::ToString,
        };
        assert_eq!(eval(&num, &d).unwrap(), serde_json::json!("42"));
        let obj = ValueExpr::Cast {
            value: Box::new(field("o")),
            to: Cast::ToString,
        };
        assert_eq!(eval(&obj, &d).unwrap(), serde_json::json!("{\"a\":1}"));
        let null = ValueExpr::Cast {
            value: Box::new(field("missing")),
            to: Cast::ToString,
        };
        assert_eq!(eval(&null, &d).unwrap(), serde_json::json!(null));
    }

    #[test]
    fn cast_to_number_parses_trimmed_strings() {
        let d = doc(&[
            ("s", serde_json::json!("  3.5 ")),
            ("bad", serde_json::json!("abc")),
            ("b", serde_json::json!(true)),
        ]);
        let ok = ValueExpr::Cast {
            value: Box::new(field("s")),
            to: Cast::ToNumber,
        };
        assert_eq!(eval(&ok, &d).unwrap(), serde_json::json!(3.5));
        let bad = ValueExpr::Cast {
            value: Box::new(field("bad")),
            to: Cast::ToNumber,
        };
        assert!(eval(&bad, &d).is_err());
        // A bool FIELD reaches the cast as its text form ("true"), so it fails
        // the string parse; a bool LITERAL hits the type-error arm directly.
        let bool_field_err = ValueExpr::Cast {
            value: Box::new(field("b")),
            to: Cast::ToNumber,
        };
        assert!(eval(&bool_field_err, &d).is_err());
        let bool_literal_err = ValueExpr::Cast {
            value: Box::new(ValueExpr::Literal {
                value: serde_json::json!(true),
            }),
            to: Cast::ToNumber,
        };
        assert_eq!(
            eval(&bool_literal_err, &d).unwrap_err().message,
            "cannot cast to number"
        );
        let null = ValueExpr::Cast {
            value: Box::new(field("missing")),
            to: Cast::ToNumber,
        };
        assert_eq!(eval(&null, &d).unwrap(), serde_json::json!(null));
    }

    #[test]
    fn cast_to_int64_requires_integral_numbers() {
        let d = doc(&[
            ("i", serde_json::json!(42)),
            ("float", serde_json::json!(3.5)),
            ("s", serde_json::json!("  7 ")),
            ("bad", serde_json::json!("8x")),
            ("b", serde_json::json!(true)),
        ]);
        let int = ValueExpr::Cast {
            value: Box::new(field("i")),
            to: Cast::ToInt64,
        };
        assert_eq!(eval(&int, &d).unwrap(), serde_json::json!(42));
        let from_str = ValueExpr::Cast {
            value: Box::new(field("s")),
            to: Cast::ToInt64,
        };
        assert_eq!(eval(&from_str, &d).unwrap(), serde_json::json!(7));
        let float = ValueExpr::Cast {
            value: Box::new(field("float")),
            to: Cast::ToInt64,
        };
        assert!(eval(&float, &d).is_err());
        let bad = ValueExpr::Cast {
            value: Box::new(field("bad")),
            to: Cast::ToInt64,
        };
        assert!(eval(&bad, &d).is_err());
        // Text extraction again: a bool FIELD arrives as "true" (string parse
        // error); a bool LITERAL hits the type-error arm.
        let bool_field_err = ValueExpr::Cast {
            value: Box::new(field("b")),
            to: Cast::ToInt64,
        };
        assert!(eval(&bool_field_err, &d).is_err());
        let bool_literal_err = ValueExpr::Cast {
            value: Box::new(ValueExpr::Literal {
                value: serde_json::json!(true),
            }),
            to: Cast::ToInt64,
        };
        assert_eq!(
            eval(&bool_literal_err, &d).unwrap_err().message,
            "cannot cast to int64"
        );
        let null = ValueExpr::Cast {
            value: Box::new(field("missing")),
            to: Cast::ToInt64,
        };
        assert_eq!(eval(&null, &d).unwrap(), serde_json::json!(null));
    }

    #[test]
    fn cast_to_boolean_accepts_postgres_literal_set() {
        let d = doc(&[
            ("b", serde_json::json!(true)),
            ("two", serde_json::json!(2)),
        ]);
        let pass = ValueExpr::Cast {
            value: Box::new(field("b")),
            to: Cast::ToBoolean,
        };
        assert_eq!(eval(&pass, &d).unwrap(), serde_json::json!(true));

        let one = ValueExpr::Literal {
            value: serde_json::json!(1),
        };
        let zero = ValueExpr::Literal {
            value: serde_json::json!(0),
        };
        for (input, want) in [(one.clone(), true), (zero.clone(), false)] {
            let e = ValueExpr::Cast {
                value: Box::new(input),
                to: Cast::ToBoolean,
            };
            assert_eq!(eval(&e, &d).unwrap(), serde_json::json!(want));
        }
        for (word, want) in [
            ("TRUE", true),
            ("t", true),
            ("Yes", true),
            ("on", true),
            ("1", true),
            ("False", false),
            ("f", false),
            ("No", false),
            ("OFF", false),
            ("0", false),
        ] {
            let e = ValueExpr::Cast {
                value: Box::new(ValueExpr::Literal {
                    value: serde_json::json!(word),
                }),
                to: Cast::ToBoolean,
            };
            assert_eq!(
                eval(&e, &d).unwrap(),
                serde_json::json!(want),
                "word {word}"
            );
        }
        let maybe = ValueExpr::Literal {
            value: serde_json::json!("maybe"),
        };
        let e = ValueExpr::Cast {
            value: Box::new(maybe),
            to: Cast::ToBoolean,
        };
        assert!(eval(&e, &d).is_err());
        let two = ValueExpr::Cast {
            value: Box::new(field("two")),
            to: Cast::ToBoolean,
        };
        assert!(eval(&two, &d).is_err());
        let null = ValueExpr::Cast {
            value: Box::new(field("missing")),
            to: Cast::ToBoolean,
        };
        assert_eq!(eval(&null, &d).unwrap(), serde_json::json!(null));
    }

    #[test]
    fn now_yields_epoch_ms_as_number() {
        assert_eq!(
            eval_value_expr(
                &ValueExpr::Now,
                &doc(&[]),
                1234567890,
                &PrincipalCtx::bypass(),
                &TableDef::default()
            )
            .unwrap(),
            serde_json::json!(1234567890)
        );
    }

    #[test]
    fn case_takes_first_match_then_otherwise() {
        let d = doc(&[
            ("status", serde_json::json!("admin")),
            ("n", serde_json::json!(5)),
        ]);
        let whens = vec![
            CaseWhen {
                when: FilterExpr::Eq {
                    field: "status".into(),
                    value: serde_json::json!("user"),
                },
                then: ValueExpr::Literal {
                    value: serde_json::json!(1),
                },
            },
            CaseWhen {
                when: FilterExpr::Eq {
                    field: "status".into(),
                    value: serde_json::json!("admin"),
                },
                then: ValueExpr::Literal {
                    value: serde_json::json!(2),
                },
            },
        ];
        let matched = ValueExpr::Case {
            whens: whens.clone(),
            otherwise: Box::new(ValueExpr::Literal {
                value: serde_json::json!(4),
            }),
        };
        assert_eq!(eval(&matched, &d).unwrap(), serde_json::json!(2));

        let unmatched_whens = vec![CaseWhen {
            when: FilterExpr::Gt {
                field: "n".into(),
                value: serde_json::json!(10),
            },
            then: ValueExpr::Literal {
                value: serde_json::json!(3),
            },
        }];
        let otherwise = ValueExpr::Case {
            whens: unmatched_whens,
            otherwise: Box::new(field("status")),
        };
        assert_eq!(eval(&otherwise, &d).unwrap(), serde_json::json!("admin"));
    }

    #[test]
    fn walk_visits_fields_and_case_when_fields() {
        let expr = ValueExpr::Concat {
            parts: vec![
                field("a"),
                ValueExpr::Case {
                    whens: vec![
                        CaseWhen {
                            when: FilterExpr::And {
                                exprs: vec![
                                    FilterExpr::Eq {
                                        field: "b".into(),
                                        value: serde_json::json!(1),
                                    },
                                    FilterExpr::Not {
                                        expr: Box::new(FilterExpr::Contains {
                                            field: "c".into(),
                                            value: serde_json::json!("x"),
                                        }),
                                    },
                                ],
                            },
                            then: field("d"),
                        },
                        CaseWhen {
                            when: FilterExpr::Exists { field: "e".into() },
                            then: ValueExpr::Literal {
                                value: serde_json::json!(1),
                            },
                        },
                    ],
                    otherwise: Box::new(field("f")),
                },
                ValueExpr::Add {
                    left: Box::new(field("g")),
                    right: Box::new(ValueExpr::Div {
                        left: Box::new(field("h")),
                        right: Box::new(ValueExpr::Coalesce {
                            parts: vec![field("i")],
                        }),
                    }),
                },
            ],
        };
        let mut seen: Vec<String> = Vec::new();
        walk_value_expr_fields(&expr, &mut |name| seen.push(name.to_string()));
        seen.sort();
        let want: Vec<String> = ["a", "b", "c", "d", "e", "f", "g", "h", "i"]
            .into_iter()
            .map(String::from)
            .collect();
        assert_eq!(seen, want);
    }

    /// A number's text is that of the form jsonb gives back, so the first write
    /// and every later one compute the same value.
    #[test]
    fn field_text_of_a_number_is_that_of_its_stored_form() {
        for (number, text) in [
            (1e16, "10000000000000000"),
            (1.5e17, "150000000000000000"),
            (-1e17, "-100000000000000000"),
            (1e20, "1e+20"),
            (5.0, "5.0"),
            (-0.0, "0.0"),
        ] {
            let d = doc(&[
                ("n", serde_json::json!(number)),
                ("a", serde_json::json!([number])),
            ]);
            assert_eq!(eval(&field("n"), &d).unwrap(), serde_json::json!(text));
            let in_array = eval(&field("a"), &d).unwrap();
            assert_eq!(in_array, serde_json::json!(format!("[{text}]")));
        }
    }
}
