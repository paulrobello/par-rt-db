//! Websearch/tsquery approximation for the in-memory `search` terminal (FM-31):
//! operand parsing, matching, scoring and snippet highlighting.

use super::*;

/// One operand of a parsed websearch query (the FM-31 harness approximation
/// of the server's `websearch_to_tsquery`): a bare word — matched as a
/// case-insensitive substring, like the pre-FM-31 token-AND approximation —
/// or a quoted phrase, whose words must appear adjacently (matched as the
/// space-joined phrase being a substring of a field, which pins adjacency
/// without a stemming model).
#[derive(Debug, Clone, PartialEq)]
pub(super) enum SearchOperand {
    Term(String),
    Phrase(Vec<String>),
}

/// Parsed approximation of the server's `websearch_to_tsquery` (FM-31).
/// `groups` are ANDed; within a group — a maximal run of operands separated
/// by the bare word `or` — any operand matching suffices. `excluded`
/// collects the `-term` / `-"phrase"` operands a matching doc must NOT
/// contain. Plain terms stay ANDed exactly as before the server's FM-31
/// upgrade (a pure superset); stemming is over-approximated as substring
/// containment, as the harness always has.
#[derive(Debug, Clone, Default)]
pub(super) struct WebsearchQuery {
    pub(super) groups: Vec<Vec<SearchOperand>>,
    pub(super) excluded: Vec<SearchOperand>,
}

/// Parses web-search operator syntax: `"exact phrase"` → adjacent-words
/// phrase, the bare word `or` (outside quotes) unions adjacent operands,
/// `-term` / `-"phrase"` negates, everything else is a plain ANDed term.
/// Degenerate input (a lone `-`, an empty phrase, a trailing unterminated
/// quote) is dropped or read to end-of-string — over-approximating where the
/// server's lexing is subtler than plain string ops can be.
pub(super) fn parse_websearch_query(text: &str) -> WebsearchQuery {
    let mut out = WebsearchQuery::default();
    let mut current: Vec<SearchOperand> = Vec::new();
    let mut or_pending = false;
    let mut chars = text.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
            continue;
        }
        // `-` at a token start negates the word or quoted phrase that
        // follows; a `-` standing alone (or before whitespace/end) is not an
        // operator and is skipped rather than read as an empty term.
        let negated = c == '-';
        if negated {
            chars.next();
            if !chars.peek().is_some_and(|n| !n.is_whitespace()) {
                continue;
            }
        }
        let operand = if chars.peek() == Some(&'"') {
            chars.next();
            let mut phrase = String::new();
            for ch in chars.by_ref() {
                if ch == '"' {
                    break;
                }
                phrase.push(ch);
            }
            let words: Vec<String> = phrase
                .split_whitespace()
                .map(|w| w.to_lowercase())
                .collect();
            (!words.is_empty()).then_some(SearchOperand::Phrase(words))
        } else {
            let mut word = String::new();
            while let Some(&ch) = chars.peek() {
                if ch.is_whitespace() || ch == '"' {
                    break;
                }
                word.push(ch);
                chars.next();
            }
            (!word.is_empty()).then_some(SearchOperand::Term(word.to_lowercase()))
        };
        let Some(operand) = operand else {
            continue;
        };
        // The bare word `or` is the union operator, not an operand; a
        // leading `or` (nothing to its left) is ignored.
        if !negated && matches!(&operand, SearchOperand::Term(t) if t == "or") {
            or_pending = !current.is_empty();
            continue;
        }
        if negated {
            out.excluded.push(operand);
            continue;
        }
        if or_pending {
            current.push(operand);
            or_pending = false;
        } else {
            if !current.is_empty() {
                out.groups.push(std::mem::take(&mut current));
            }
            current.push(operand);
        }
    }
    if !current.is_empty() {
        out.groups.push(current);
    }
    out
}

/// True when `op` matches any of `field_texts` (all pre-lowercased): a Term
/// is a substring of some field; a Phrase is its space-joined words
/// appearing contiguously in some field.
pub(super) fn search_operand_matches(op: &SearchOperand, field_texts: &[String]) -> bool {
    match op {
        SearchOperand::Term(t) => field_texts.iter().any(|f| f.contains(t.as_str())),
        SearchOperand::Phrase(words) => {
            let joined = words.join(" ");
            field_texts.iter().any(|f| f.contains(joined.as_str()))
        }
    }
}

/// The positive lexemes of a parsed websearch query: every plain term plus
/// every word of every phrase, across all or-groups. Excluded (`-term`)
/// operands are not lexemes a hit is scored or highlighted on, so they are
/// left out. Shared by [`tsquery_score`] and [`attach_search_snippets`] so the
/// two cannot drift — note they CONSUME the list differently (scoring by exact
/// token membership, highlighting by substring containment).
pub(super) fn positive_lexemes(parsed: &WebsearchQuery) -> Vec<String> {
    parsed
        .groups
        .iter()
        .flatten()
        .flat_map(|op| match op {
            SearchOperand::Term(t) => vec![t.clone()],
            SearchOperand::Phrase(words) => words.clone(),
        })
        .collect()
}

/// The text a doc contributes to full-text matching for one indexed field —
/// a port of TS `ftsStringify` (`ts-client/src/in_memory/query.ts:50-55`).
/// Absent/null contributes nothing, strings ride verbatim, numbers and
/// booleans stringify, anything else falls back to its JSON form.
pub(super) fn fts_stringify(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(other) => other.to_string(),
    }
}

/// Lowercase, then the maximal ASCII-alphanumeric runs — a port of TS
/// `ftsTokens` (`ts-client/src/in_memory/query.ts:61-63`, `/[a-z0-9]+/g` over
/// the lowercased text). The harness's stand-in for the lexemes
/// `to_tsvector` produces; stemming and stopwords are deliberately not
/// modelled.
pub(super) fn fts_tokens(s: &str) -> Vec<String> {
    s.to_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_string)
        .collect()
}

/// The tsquery relevance stand-in every client engine pins for cross-runner
/// agreement (ENH-030; ts `executeSearchTerminal`): how many tokens of the
/// doc's search text — the search index's declared fields, stringified and
/// concatenated — are positive query lexemes. Like the server's `ts_rank` it
/// is monotonic in query-lexeme frequency, which is what makes a paged split
/// land the same way on every runner even though the scores themselves differ.
pub(super) fn tsquery_score(
    doc: &Value,
    index_fields: &[String],
    positives: &std::collections::HashSet<&str>,
) -> i64 {
    let source = index_fields
        .iter()
        .map(|f| fts_stringify(doc.get(f)))
        .collect::<Vec<_>>()
        .join(" ");
    fts_tokens(&source)
        .iter()
        .filter(|t| positives.contains(t.as_str()))
        .count() as i64
}

/// Lowercased string values of the index's fields on `doc` (missing and
/// non-string fields contribute nothing) — the searchable text per doc.
pub(super) fn search_field_texts(doc: &Value, index_fields: &[String]) -> Vec<String> {
    index_fields
        .iter()
        .filter_map(|f| doc.get(f).and_then(Value::as_str))
        .map(|s| s.to_lowercase())
        .collect()
}

/// `&`, `<` and `>` of one snippet word as HTML entities — the three
/// replacements the server's `snippet_column` applies to each source column.
fn html_escape(word: &str) -> String {
    word.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Attaches the harness's `_searchSnippet` approximation (FM-31) to every
/// hit: a plain excerpt of at most 35 words over the index's fields (joined
/// like the server's `concat_ws(' ', …)` headline source), with every word
/// containing a matched term wrapped in `<mark>…</mark>` (the server's
/// ts_headline StartSel/StopSel; MaxWords=35). Each stored word is
/// HTML-escaped like the server's headline source, so only these `<mark>`
/// tags are raw markup. The excerpt window is centered on the first matched
/// word so it shows why the doc is a hit.
pub(super) fn attach_search_snippets(
    rows: &mut [Value],
    index_fields: &[String],
    parsed: &WebsearchQuery,
) {
    // Substring containment, not token equality — a word is marked when it
    // CONTAINS a lexeme, which is how the pre-ENH-030 highlighter behaved.
    let terms = positive_lexemes(parsed);
    for doc in rows.iter_mut() {
        let text = index_fields
            .iter()
            .filter_map(|f| doc.get(f).and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(" ");
        let marked = |w: &str| {
            let lw = w.to_lowercase();
            terms.iter().any(|t| lw.contains(t.as_str()))
        };
        let words: Vec<&str> = text.split_whitespace().collect();
        let first = words.iter().position(|w| marked(w)).unwrap_or(0);
        let start = first.saturating_sub(15);
        let end = (start + 35).min(words.len());
        let snippet = words[start..end]
            .iter()
            .map(|w| {
                let escaped = html_escape(w);
                if marked(w) {
                    format!("<mark>{escaped}</mark>")
                } else {
                    escaped
                }
            })
            .collect::<Vec<_>>()
            .join(" ");
        if let Some(obj) = doc.as_object_mut() {
            obj.insert("_searchSnippet".to_string(), Value::String(snippet));
        }
    }
}
