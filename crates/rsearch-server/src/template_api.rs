//! OpenSearch index templates: composable `_index_template`, reusable
//! `_component_template`, legacy `_template`, the `_simulate` APIs and
//! `_cat/templates`. Templates are validated here (mappings through
//! rSearch's own mapping rules, so a stored template always yields an
//! index rSearch can build) and applied by the metastore whenever an
//! index is created.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};

use rsearch_metastore::{
    ComponentTemplate, Composed, IndexTemplate, LegacyTemplate, MetastoreError, StreamMode, TemplateBody,
    TemplateSet, glob_matches, normalize_settings, patterns_overlap,
};

use crate::alias_api::{Reject, alias_body, parse_alias_map};
use crate::cat_api::CatParams;
use crate::search_api::es_error;
use crate::state::AppState;

impl AppState {
    /// Every template, re-read only after this node applied a template
    /// change (the metastore's template generation moved).
    pub async fn cached_templates(&self) -> Result<Arc<TemplateSet>, MetastoreError> {
        let generation = self.metastore.template_generation();
        if let Some((cached, set)) = self.templates.lock().unwrap().as_ref()
            && *cached == generation
        {
            return Ok(set.clone());
        }
        let set = Arc::new(self.metastore.templates().await?);
        *self.templates.lock().unwrap() = Some((generation, set.clone()));
        Ok(set)
    }
}

fn reject(status: StatusCode, error_type: &str, reason: &str) -> Reject {
    Box::new(es_error(status, error_type, reason))
}

fn invalid_template(name: &str, cause: &str) -> Reject {
    reject(
        StatusCode::BAD_REQUEST,
        "invalid_index_template_exception",
        &format!("index_template [{name}] invalid, cause [{cause}]"),
    )
}

fn template_error(e: MetastoreError) -> Response {
    match e {
        MetastoreError::Rejected {
            status,
            error_type,
            reason,
        } => es_error(
            StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST),
            &error_type,
            &reason,
        ),
        e => es_error(StatusCode::INTERNAL_SERVER_ERROR, "internal_error", &e.to_string()),
    }
}

fn parse_body(body: &str) -> Result<Value, Reject> {
    if body.trim().is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_str(body)
        .map_err(|e| reject(StatusCode::BAD_REQUEST, "parse_exception", &format!("invalid body: {e}")))
}

fn as_object<'a>(v: &'a Value, what: &str) -> Result<&'a Map<String, Value>, Reject> {
    v.as_object().ok_or_else(|| {
        reject(
            StatusCode::BAD_REQUEST,
            "x_content_parse_exception",
            &format!("[{what}] must be an object"),
        )
    })
}

fn patterns(v: &Value) -> Result<Vec<String>, Reject> {
    match v {
        Value::String(s) => Ok(vec![s.clone()]),
        Value::Array(items) => items
            .iter()
            .map(|i| {
                i.as_str().map(str::to_string).ok_or_else(|| {
                    reject(
                        StatusCode::BAD_REQUEST,
                        "x_content_parse_exception",
                        "[index_patterns] must be strings",
                    )
                })
            })
            .collect(),
        _ => Err(reject(
            StatusCode::BAD_REQUEST,
            "x_content_parse_exception",
            "[index_patterns] must be a string or an array of strings",
        )),
    }
}

/// An integer field that may arrive as a number or a numeric string.
fn int(v: &Value, field: &str) -> Result<i64, Reject> {
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .ok_or_else(|| {
            reject(
                StatusCode::BAD_REQUEST,
                "x_content_parse_exception",
                &format!("[{field}] must be an integer"),
            )
        })
}

/// Name and pattern rules every template kind shares.
fn validate_names(name: &str, index_patterns: &[String]) -> Result<(), Reject> {
    if name != name.to_lowercase() {
        return Err(invalid_template(name, "Validation Failed: 1: name must be lower cased;"));
    }
    if let Some(p) = index_patterns.iter().find(|p| p.starts_with('_')) {
        return Err(invalid_template(
            name,
            &format!("Validation Failed: 1: index_pattern [{p}] must not start with '_';"),
        ));
    }
    Ok(())
}

/// Which template kind a body belongs to: decides error wording.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Index,
    Component,
    Legacy,
}

/// Parse a `template` block (or a legacy template's top-level
/// settings/mappings/aliases): normalize settings, validate and
/// canonicalize mappings, parse aliases.
fn parse_template_body(
    name: &str,
    kind: Kind,
    settings: Option<&Value>,
    mappings: Option<&Value>,
    aliases: Option<&Value>,
) -> Result<TemplateBody, Reject> {
    let settings = settings.map(normalize_settings);
    if let Some(s) = &settings {
        for key in ["number_of_shards", "number_of_replicas"] {
            if let Some(v) = s.pointer(&format!("/index/{key}"))
                && v.as_str().is_none_or(|v| v.parse::<u32>().is_err())
            {
                let shown = v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string());
                return Err(invalid_template(
                    name,
                    &format!("Validation Failed: 1: Failed to parse value [{shown}] for setting [index.{key}];"),
                ));
            }
        }
        if let Some(mode) = s.pointer("/index/mode")
            && mode.as_str().and_then(StreamMode::parse).is_none()
        {
            return Err(reject(
                StatusCode::BAD_REQUEST,
                "illegal_argument_exception",
                &format!("unknown index mode {mode} (expected 'log' or 'document')"),
            ));
        }
    }
    let (mappings, canonical_mappings) = match mappings {
        None | Some(Value::Null) => (None, None),
        Some(m) => {
            let obj = as_object(m, "mappings")?;
            if obj.len() == 1 && obj.get("_doc").is_some_and(|d| d.get("properties").is_some()) {
                return Err(reject(
                    StatusCode::BAD_REQUEST,
                    "illegal_argument_exception",
                    "The mapping definition cannot be nested under a type",
                ));
            }
            match rsearch_index::IndexMapping::from_request(m, settings.as_ref()) {
                Ok(parsed) => (Some(m.clone()), Some(parsed.to_json())),
                Err(e) if kind == Kind::Index => {
                    let error_type = crate::search_api::mapping_error_type(&e);
                    return Err(Box::new(
                        (
                            StatusCode::BAD_REQUEST,
                            Json(json!({
                                "error": {
                                    "type": "illegal_argument_exception",
                                    "reason": format!("composable template [{name}] template after composition is invalid"),
                                    "root_cause": [{"type": "illegal_argument_exception",
                                        "reason": format!("composable template [{name}] template after composition is invalid")}],
                                    "caused_by": {
                                        "type": "illegal_argument_exception",
                                        "reason": format!("invalid composite mappings for [{name}]"),
                                        "caused_by": {"type": error_type, "reason": e.to_string()},
                                    },
                                },
                                "status": 400,
                            })),
                        )
                            .into_response(),
                    ));
                }
                Err(e) => return Err(Box::new(crate::search_api::mapping_error(&e))),
            }
        }
    };
    let aliases = match aliases {
        None | Some(Value::Null) => None,
        Some(a) => Some(parse_alias_map(a)?),
    };
    Ok(TemplateBody {
        settings,
        mappings,
        canonical_mappings,
        aliases,
    })
}

fn unknown_field(context: &str, key: &str) -> Reject {
    reject(
        StatusCode::BAD_REQUEST,
        "x_content_parse_exception",
        &format!("[{context}] unknown field [{key}]"),
    )
}

/// The `template` object of a composable or component template.
fn parse_template_block(name: &str, kind: Kind, v: &Value) -> Result<TemplateBody, Reject> {
    let obj = as_object(v, "template")?;
    if let Some(key) = obj.keys().find(|k| !matches!(k.as_str(), "settings" | "mappings" | "aliases")) {
        return Err(unknown_field("template", key));
    }
    parse_template_body(name, kind, obj.get("settings"), obj.get("mappings"), obj.get("aliases"))
}

fn parse_index_template(name: &str, body: &Value) -> Result<IndexTemplate, Reject> {
    let obj = as_object(body, "index_template")?;
    let mut t = IndexTemplate::default();
    let mut have_patterns = false;
    for (key, v) in obj {
        match key.as_str() {
            "index_patterns" => {
                t.index_patterns = patterns(v)?;
                have_patterns = true;
            }
            "template" => t.template = Some(parse_template_block(name, Kind::Index, v)?),
            "composed_of" => t.composed_of = patterns(v)?,
            "priority" => t.priority = Some(int(v, key)?),
            "version" => t.version = Some(int(v, key)?),
            "_meta" => t.meta = Some(v.clone()),
            "data_stream" => {
                let mut ds = as_object(v, "data_stream")?.clone();
                ds.entry("timestamp_field")
                    .or_insert_with(|| json!({"name": "@timestamp"}));
                t.data_stream = Some(Value::Object(ds));
            }
            other => return Err(unknown_field("index_template", other)),
        }
    }
    if !have_patterns {
        return Err(reject(StatusCode::BAD_REQUEST, "illegal_argument_exception", "Required [index_patterns]"));
    }
    validate_names(name, &t.index_patterns)?;
    Ok(t)
}

fn parse_component_template(name: &str, body: &Value) -> Result<ComponentTemplate, Reject> {
    let obj = as_object(body, "component_template")?;
    let mut t = ComponentTemplate::default();
    let mut have_template = false;
    for (key, v) in obj {
        match key.as_str() {
            "template" => {
                t.template = parse_template_block(name, Kind::Component, v)?;
                have_template = true;
            }
            "version" => t.version = Some(int(v, key)?),
            "_meta" => t.meta = Some(v.clone()),
            other => return Err(unknown_field("component_template", other)),
        }
    }
    if !have_template {
        return Err(reject(StatusCode::BAD_REQUEST, "illegal_argument_exception", "Required [template]"));
    }
    validate_names(name, &[])?;
    Ok(t)
}

fn parse_legacy_template(name: &str, body: &Value) -> Result<LegacyTemplate, Reject> {
    let obj = as_object(body, "template")?;
    if let Some(key) = obj.keys().find(|k| {
        !matches!(
            k.as_str(),
            "index_patterns" | "order" | "version" | "settings" | "mappings" | "aliases"
        )
    }) {
        return Err(reject(
            StatusCode::BAD_REQUEST,
            "parse_exception",
            &format!("unknown key [{key}] in the template "),
        ));
    }
    let index_patterns = match obj.get("index_patterns") {
        Some(v) => patterns(v)?,
        None => Vec::new(),
    };
    if index_patterns.is_empty() {
        return Err(reject(
            StatusCode::BAD_REQUEST,
            "action_request_validation_exception",
            "Validation Failed: 1: index patterns are missing;",
        ));
    }
    validate_names(name, &index_patterns)?;
    Ok(LegacyTemplate {
        index_patterns,
        order: match obj.get("order") {
            Some(v) => int(v, "order")?,
            None => 0,
        },
        version: obj.get("version").map(|v| int(v, "version")).transpose()?,
        body: parse_template_body(
            name,
            Kind::Legacy,
            obj.get("settings"),
            obj.get("mappings"),
            obj.get("aliases"),
        )?,
    })
}

/// A composable template is also validated as composed: its components'
/// mappings plus its own must still form a valid rSearch mapping.
fn validate_composition(name: &str, set: &TemplateSet, t: &IndexTemplate) -> Result<(), Reject> {
    let composed = set.compose_index_template(t);
    if let Some(canonical) = &composed.canonical_mappings
        && let Err(e) = rsearch_index::IndexMapping::from_json(canonical)
    {
        return Err(reject(
            StatusCode::BAD_REQUEST,
            "illegal_argument_exception",
            &format!("composable template [{name}] template after composition is invalid: {e}"),
        ));
    }
    Ok(())
}

#[derive(serde::Deserialize, Default)]
pub struct PutParams {
    create: Option<String>,
}

impl PutParams {
    fn create(&self) -> bool {
        self.create.as_deref().is_some_and(|v| v.is_empty() || v == "true")
    }
}

fn acknowledged() -> Response {
    Json(json!({"acknowledged": true})).into_response()
}

// ---- composable ----

/// PUT/POST /_index_template/{name}
pub async fn put_index_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(params): Query<PutParams>,
    body: String,
) -> Response {
    let template = match parse_body(&body).and_then(|b| parse_index_template(&name, &b)) {
        Ok(t) => t,
        Err(r) => return *r,
    };
    let set = match state.cached_templates().await {
        Ok(s) => s,
        Err(e) => return template_error(e),
    };
    if let Err(r) = validate_composition(&name, &set, &template) {
        return *r;
    }
    match state
        .metastore
        .put_index_template(&name, template, params.create())
        .await
    {
        Ok(()) => acknowledged(),
        Err(e) => template_error(e),
    }
}

fn render_body(body: &TemplateBody) -> Value {
    let mut out = Map::new();
    if let Some(s) = &body.settings {
        out.insert("settings".into(), s.clone());
    }
    if let Some(m) = &body.mappings {
        out.insert("mappings".into(), m.clone());
    }
    if let Some(a) = &body.aliases {
        out.insert("aliases".into(), render_aliases(a));
    }
    Value::Object(out)
}

fn render_aliases(aliases: &BTreeMap<String, rsearch_metastore::AliasProps>) -> Value {
    Value::Object(aliases.iter().map(|(n, p)| (n.clone(), alias_body(p))).collect())
}

fn render_index_template(t: &IndexTemplate) -> Value {
    let mut out = Map::new();
    out.insert("index_patterns".into(), json!(t.index_patterns));
    if let Some(body) = &t.template {
        out.insert("template".into(), render_body(body));
    }
    if !t.composed_of.is_empty() {
        out.insert("composed_of".into(), json!(t.composed_of));
    }
    if let Some(p) = t.priority {
        out.insert("priority".into(), json!(p));
    }
    if let Some(v) = t.version {
        out.insert("version".into(), json!(v));
    }
    if let Some(m) = &t.meta {
        out.insert("_meta".into(), m.clone());
    }
    if let Some(d) = &t.data_stream {
        out.insert("data_stream".into(), d.clone());
    }
    Value::Object(out)
}

/// GET /_index_template[/{name}] (HEAD too). `name` may be a glob.
async fn get_index_templates_inner(state: AppState, name: Option<&str>) -> Response {
    let set = match state.cached_templates().await {
        Ok(s) => s,
        Err(e) => return template_error(e),
    };
    let items: Vec<Value> = set
        .index
        .iter()
        .filter(|(n, _)| name.is_none_or(|p| glob_matches(p, n)))
        .map(|(n, t)| json!({"name": n, "index_template": render_index_template(t)}))
        .collect();
    match name {
        Some(p) if items.is_empty() && !p.contains('*') => es_error(
            StatusCode::NOT_FOUND,
            "resource_not_found_exception",
            &format!("index template matching [{p}] not found"),
        ),
        Some(_) if items.is_empty() => {
            (StatusCode::NOT_FOUND, Json(json!({"index_templates": []}))).into_response()
        }
        _ => Json(json!({"index_templates": items})).into_response(),
    }
}

pub async fn get_index_templates(State(state): State<AppState>) -> Response {
    get_index_templates_inner(state, None).await
}

pub async fn get_index_template(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    get_index_templates_inner(state, Some(&name)).await
}

/// DELETE /_index_template/{name} (name or glob)
pub async fn delete_index_template(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    match state.metastore.delete_index_templates(&name).await {
        Ok(_) => acknowledged(),
        Err(e) => template_error(e),
    }
}

// ---- component ----

/// PUT/POST /_component_template/{name}
pub async fn put_component_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(params): Query<PutParams>,
    body: String,
) -> Response {
    let template = match parse_body(&body).and_then(|b| parse_component_template(&name, &b)) {
        Ok(t) => t,
        Err(r) => return *r,
    };
    match state
        .metastore
        .put_component_template(&name, template, params.create())
        .await
    {
        Ok(()) => acknowledged(),
        Err(e) => template_error(e),
    }
}

async fn get_component_templates_inner(state: AppState, name: Option<&str>) -> Response {
    let set = match state.cached_templates().await {
        Ok(s) => s,
        Err(e) => return template_error(e),
    };
    let items: Vec<Value> = set
        .component
        .iter()
        .filter(|(n, _)| name.is_none_or(|p| glob_matches(p, n)))
        .map(|(n, t)| {
            let mut ct = Map::new();
            ct.insert("template".into(), render_body(&t.template));
            if let Some(v) = t.version {
                ct.insert("version".into(), json!(v));
            }
            if let Some(m) = &t.meta {
                ct.insert("_meta".into(), m.clone());
            }
            json!({"name": n, "component_template": ct})
        })
        .collect();
    match name {
        Some(p) if items.is_empty() && !p.contains('*') => es_error(
            StatusCode::NOT_FOUND,
            "resource_not_found_exception",
            &format!("component template matching [{p}] not found"),
        ),
        Some(_) if items.is_empty() => {
            (StatusCode::NOT_FOUND, Json(json!({"component_templates": []}))).into_response()
        }
        _ => Json(json!({"component_templates": items})).into_response(),
    }
}

pub async fn get_component_templates(State(state): State<AppState>) -> Response {
    get_component_templates_inner(state, None).await
}

pub async fn get_component_template(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    get_component_templates_inner(state, Some(&name)).await
}

/// DELETE /_component_template/{name} (name or glob)
pub async fn delete_component_template(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    match state.metastore.delete_component_templates(&name).await {
        Ok(_) => acknowledged(),
        Err(e) => template_error(e),
    }
}

// ---- legacy ----

/// PUT/POST /_template/{name}
pub async fn put_legacy_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(params): Query<PutParams>,
    body: String,
) -> Response {
    let template = match parse_body(&body).and_then(|b| parse_legacy_template(&name, &b)) {
        Ok(t) => t,
        Err(r) => return *r,
    };
    match state
        .metastore
        .put_legacy_template(&name, template, params.create())
        .await
    {
        Ok(()) => acknowledged(),
        Err(e) => template_error(e),
    }
}

async fn get_legacy_templates_inner(state: AppState, names: Option<&str>) -> Response {
    let set = match state.cached_templates().await {
        Ok(s) => s,
        Err(e) => return template_error(e),
    };
    let patterns: Option<Vec<&str>> = names.map(|n| n.split(',').map(str::trim).collect());
    let mut out = Map::new();
    for (n, t) in &set.legacy {
        if patterns.as_ref().is_some_and(|ps| !ps.iter().any(|p| glob_matches(p, n))) {
            continue;
        }
        let mut body = Map::new();
        body.insert("order".into(), json!(t.order));
        if let Some(v) = t.version {
            body.insert("version".into(), json!(v));
        }
        body.insert("index_patterns".into(), json!(t.index_patterns));
        body.insert("settings".into(), t.body.settings.clone().unwrap_or_else(|| json!({})));
        body.insert("mappings".into(), t.body.mappings.clone().unwrap_or_else(|| json!({})));
        body.insert(
            "aliases".into(),
            t.body.aliases.as_ref().map(render_aliases).unwrap_or_else(|| json!({})),
        );
        out.insert(n.clone(), Value::Object(body));
    }
    let status = if names.is_some() && out.is_empty() {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::OK
    };
    (status, Json(Value::Object(out))).into_response()
}

pub async fn get_legacy_templates(State(state): State<AppState>) -> Response {
    get_legacy_templates_inner(state, None).await
}

pub async fn get_legacy_template(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    get_legacy_templates_inner(state, Some(&name)).await
}

/// DELETE /_template/{name} (name or glob)
pub async fn delete_legacy_template(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    match state.metastore.delete_legacy_templates(&name).await {
        Ok(_) => acknowledged(),
        Err(e) => template_error(e),
    }
}

// ---- simulate ----

/// The `template` section of a simulate response.
fn render_composed(c: &Composed) -> Value {
    let mut out = Map::new();
    out.insert("settings".into(), c.settings.clone());
    if let Some(m) = &c.mappings {
        out.insert("mappings".into(), m.clone());
    }
    out.insert("aliases".into(), render_aliases(&c.aliases));
    Value::Object(out)
}

/// Templates other than `except` whose patterns satisfy `hit`.
fn overlapping(set: &TemplateSet, except: Option<&str>, hit: impl Fn(&[String]) -> bool) -> Vec<Value> {
    let composable = set.index.iter().map(|(n, t)| (n, &t.index_patterns));
    let legacy = set.legacy.iter().map(|(n, t)| (n, &t.index_patterns));
    let mut out: Vec<(&String, &Vec<String>)> = composable
        .chain(legacy)
        .filter(|(n, p)| Some(n.as_str()) != except && hit(p))
        .collect();
    out.sort_by(|a, b| a.0.cmp(b.0));
    out.into_iter()
        .map(|(n, p)| json!({"name": n, "index_patterns": p}))
        .collect()
}

/// POST /_index_template/_simulate_index/{name}: what creating `name`
/// would apply from composable templates (`{}` when none matches).
pub async fn simulate_index(State(state): State<AppState>, Path(index): Path<String>) -> Response {
    let set = match state.cached_templates().await {
        Ok(s) => s,
        Err(e) => return template_error(e),
    };
    let Some((chosen, template)) = set.matching_index_template(&index) else {
        return Json(json!({})).into_response();
    };
    let composed = set.compose_index_template(template);
    let overlaps = overlapping(&set, Some(chosen), |p| p.iter().any(|p| glob_matches(p, &index)));
    Json(json!({"template": render_composed(&composed), "overlapping": overlaps})).into_response()
}

/// POST /_index_template/_simulate/{name}: a stored template, composed.
pub async fn simulate_named(State(state): State<AppState>, Path(name): Path<String>) -> Response {
    let set = match state.cached_templates().await {
        Ok(s) => s,
        Err(e) => return template_error(e),
    };
    let Some(template) = set.index.get(&name) else {
        return es_error(
            StatusCode::NOT_FOUND,
            "resource_not_found_exception",
            &format!("index template matching [{name}] not found"),
        );
    };
    simulate_response(&set, Some(&name), template)
}

/// POST /_index_template/_simulate: a template from the body, composed
/// with the stored components, without storing it.
pub async fn simulate_body(State(state): State<AppState>, body: String) -> Response {
    let template = match parse_body(&body).and_then(|b| parse_index_template("simulate", &b)) {
        Ok(t) => t,
        Err(r) => return *r,
    };
    let set = match state.cached_templates().await {
        Ok(s) => s,
        Err(e) => return template_error(e),
    };
    simulate_response(&set, None, &template)
}

fn simulate_response(set: &TemplateSet, name: Option<&str>, template: &IndexTemplate) -> Response {
    let composed = set.compose_index_template(template);
    let overlaps = overlapping(set, name, |p| patterns_overlap(p, &template.index_patterns));
    Json(json!({"template": render_composed(&composed), "overlapping": overlaps})).into_response()
}

// ---- index creation ----

/// What `PUT /{index}` creates a new index with: the matching templates
/// composed, the request body laid over them (settings, mappings and
/// aliases), validated as a whole.
pub(crate) struct CreatePlan {
    pub mode: StreamMode,
    pub mapping: Option<Value>,
    pub aliases: BTreeMap<String, rsearch_metastore::AliasProps>,
    /// Flat `index.*` settings the index stores (16.4).
    pub settings: BTreeMap<String, Value>,
}

pub(crate) async fn plan_create(
    state: &AppState,
    index: &str,
    body: &Value,
    body_mode: Option<StreamMode>,
) -> Result<CreatePlan, Reject> {
    let set = state
        .cached_templates()
        .await
        .map_err(|e| Box::new(template_error(e)))?;
    let composed = set.compose_for(index).unwrap_or_else(|| Composed {
        settings: json!({}),
        ..Default::default()
    });
    let settings = match body.get("settings") {
        Some(s) => rsearch_metastore::merge_settings(&composed.settings, &normalize_settings(s)),
        None => composed.settings.clone(),
    };
    let mode = body_mode
        .or_else(|| composed.mode().and_then(StreamMode::parse))
        .unwrap_or(StreamMode::Log);
    let body_mapping = match body.get("mappings") {
        Some(m) => match rsearch_index::IndexMapping::from_request(m, Some(&settings)) {
            Ok(parsed) => Some(parsed.to_json()),
            Err(e) => return Err(Box::new(crate::search_api::mapping_error(&e))),
        },
        None => None,
    };
    let mapping = match (composed.canonical_mappings.clone(), body_mapping) {
        (Some(base), Some(over)) => Some(rsearch_metastore::merge_mappings(&base, &over)),
        (base, over) => over.or(base),
    };
    if let Some(m) = &mapping
        && let Err(e) = rsearch_index::IndexMapping::from_json(m)
    {
        return Err(Box::new(crate::search_api::mapping_error(&e)));
    }
    let mut aliases = composed.aliases.clone();
    if let Some(a) = body.get("aliases") {
        aliases.extend(parse_alias_map(a)?);
    }
    let stored = rsearch_metastore::stored_settings(&settings);
    crate::index_settings::validate_create(&stored)?;
    Ok(CreatePlan {
        mode,
        mapping,
        aliases,
        settings: stored,
    })
}

// ---- _cat/templates ----

/// GET /_cat/templates[/{name}]: legacy and composable templates.
async fn cat_templates_inner(state: AppState, name: Option<&str>, params: CatParams) -> Response {
    let set = match state.cached_templates().await {
        Ok(s) => s,
        Err(e) => return template_error(e),
    };
    let list = |p: &[String]| format!("[{}]", p.join(", "));
    let mut rows: Vec<(String, Vec<Option<String>>)> = Vec::new();
    for (n, t) in &set.legacy {
        rows.push((
            n.clone(),
            vec![
                Some(n.clone()),
                Some(list(&t.index_patterns)),
                Some(t.order.to_string()),
                t.version.map(|v| v.to_string()),
                Some(String::new()),
            ],
        ));
    }
    for (n, t) in &set.index {
        rows.push((
            n.clone(),
            vec![
                Some(n.clone()),
                Some(list(&t.index_patterns)),
                Some(t.priority.unwrap_or(0).to_string()),
                t.version.map(|v| v.to_string()),
                Some(list(&t.composed_of)),
            ],
        ));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    let rows = rows
        .into_iter()
        .filter(|(n, _)| name.is_none_or(|p| glob_matches(p, n)))
        .map(|(_, r)| r)
        .collect();
    crate::cat_api::render(&["name", "index_patterns", "order", "version", "composed_of"], rows, &params)
}

pub async fn cat_templates(State(state): State<AppState>, Query(params): Query<CatParams>) -> Response {
    cat_templates_inner(state, None, params).await
}

pub async fn cat_templates_named(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(params): Query<CatParams>,
) -> Response {
    cat_templates_inner(state, Some(&name), params).await
}
