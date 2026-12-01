//! Shared `_cat` rendering: aligned text (with `?v` headers) or
//! `?format=json`, with `?h=` column selection.

use axum::Json;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value};

use rsearch_metastore::glob_matches;

/// The common `_cat` query parameters.
#[derive(serde::Deserialize, Default)]
pub struct CatParams {
    pub format: Option<String>,
    pub v: Option<String>,
    pub h: Option<String>,
}

fn flag(v: &Option<String>) -> bool {
    v.as_deref().is_some_and(|v| v.is_empty() || v == "true")
}

/// Render `rows` (one value per entry of `columns`; `None` is JSON null
/// and an empty text cell) as OpenSearch's `_cat` APIs do.
pub fn render(columns: &[&str], rows: Vec<Vec<Option<String>>>, params: &CatParams) -> Response {
    let keep: Vec<usize> = match params.h.as_deref() {
        Some(h) if !h.is_empty() => {
            let wanted: Vec<&str> = h.split(',').map(str::trim).filter(|w| !w.is_empty()).collect();
            (0..columns.len())
                .filter(|&i| wanted.iter().any(|w| glob_matches(w, columns[i])))
                .collect()
        }
        _ => (0..columns.len()).collect(),
    };
    if params.format.as_deref() == Some("json") {
        let out: Vec<Value> = rows
            .iter()
            .map(|row| {
                let obj: Map<String, Value> = keep
                    .iter()
                    .map(|&i| {
                        let v = row[i].clone().map(Value::String).unwrap_or(Value::Null);
                        (columns[i].to_string(), v)
                    })
                    .collect();
                Value::Object(obj)
            })
            .collect();
        return Json(out).into_response();
    }
    let mut table: Vec<Vec<String>> = Vec::with_capacity(rows.len() + 1);
    if flag(&params.v) {
        table.push(keep.iter().map(|&i| columns[i].to_string()).collect());
    }
    table.extend(
        rows.into_iter()
            .map(|row| keep.iter().map(|&i| row[i].clone().unwrap_or_default()).collect()),
    );
    let widths: Vec<usize> = (0..keep.len())
        .map(|i| table.iter().map(|r| r[i].len()).max().unwrap_or(0))
        .collect();
    let mut text = String::new();
    // Every column but the last is padded to its width, as OpenSearch
    // renders it (trailing blanks of padded cells included).
    for row in &table {
        let last = row.len().saturating_sub(1);
        let line: Vec<String> = row
            .iter()
            .zip(&widths)
            .enumerate()
            .map(|(i, (v, w))| if i == last { v.clone() } else { format!("{v:<w$}") })
            .collect();
        text.push_str(&line.join(" "));
        text.push('\n');
    }
    (
        [(axum::http::header::CONTENT_TYPE, "text/plain; charset=UTF-8")],
        text,
    )
        .into_response()
}
