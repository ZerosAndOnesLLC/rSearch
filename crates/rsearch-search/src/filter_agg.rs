//! OpenSearch `filter` aggregations.
//!
//! Tantivy's `filter` aggregation takes a tantivy query string or a
//! [`QueryBuilder`], not OpenSearch query DSL. The request's `filter`
//! bodies are swapped for a placeholder builder before the aggregations
//! are parsed; each split then compiles the original DSL against its own
//! schema (field ordinals are per split) and installs the compiled query.

use std::sync::Arc;

use serde_json::{Map, Value};
use tantivy::aggregation::agg_req::{AggregationVariants, Aggregations};
use tantivy::aggregation::bucket::{FilterAggregation, QueryBuilder};
use tantivy::query::Query;
use tantivy::schema::Schema;
use tantivy::tokenizer::TokenizerManager;

use crate::error::SearchResult;

/// The typetag name of [`CompiledFilter`] in a rewritten aggs body.
const PLACEHOLDER_TYPE: &str = "rsearch_dsl_filter";

/// A filter query compiled for one split. Deserialized from the
/// placeholder it is empty; [`attach_filters`] fills it per split.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct CompiledFilter {
    #[serde(skip)]
    query: Option<Arc<dyn Query>>,
}

#[typetag::serde(name = "rsearch_dsl_filter")]
impl QueryBuilder for CompiledFilter {
    fn build_query(&self, _schema: &Schema, _tokenizers: &TokenizerManager) -> tantivy::Result<Box<dyn Query>> {
        match &self.query {
            Some(query) => Ok(query.box_clone()),
            None => Err(tantivy::TantivyError::InvalidArgument(
                "filter aggregation query was not compiled for this split".to_string(),
            )),
        }
    }

    fn box_clone(&self) -> Box<dyn QueryBuilder> {
        Box::new(self.clone())
    }
}

/// The sub-aggregations map of one aggregation definition.
fn sub_aggs(def: &Value) -> Option<&Value> {
    def.get("aggs").or_else(|| def.get("aggregations"))
}

/// Whether any (nested) aggregation in `aggs` is a `filter`.
pub(crate) fn has_filters(aggs: &Value) -> bool {
    aggs.as_object().is_some_and(|map| {
        map.values()
            .any(|def| def.get("filter").is_some() || sub_aggs(def).is_some_and(has_filters))
    })
}

/// `aggs` with every `filter` body replaced by the placeholder builder, so
/// it parses as tantivy aggregations (and field rewriting never touches
/// the query inside).
pub(crate) fn placeholder_filters(aggs: &Value) -> Value {
    let Some(map) = aggs.as_object() else {
        return aggs.clone();
    };
    let out: Map<String, Value> = map
        .iter()
        .map(|(name, def)| {
            let Some(def_map) = def.as_object() else {
                return (name.clone(), def.clone());
            };
            let rewritten: Map<String, Value> = def_map
                .iter()
                .map(|(key, value)| match key.as_str() {
                    "filter" => (key.clone(), serde_json::json!({ "type": PLACEHOLDER_TYPE })),
                    "aggs" | "aggregations" => (key.clone(), placeholder_filters(value)),
                    _ => (key.clone(), value.clone()),
                })
                .collect();
            (name.clone(), Value::Object(rewritten))
        })
        .collect();
    Value::Object(out)
}

/// Install the compiled query of every `filter` aggregation in `aggs`;
/// `request` is the original aggs body, walked alongside by name.
pub(crate) fn attach_filters(
    aggs: &mut Aggregations,
    request: &Value,
    compile: &mut dyn FnMut(&Value) -> SearchResult<Box<dyn Query>>,
) -> SearchResult<()> {
    for (name, agg) in aggs.iter_mut() {
        let Some(def) = request.get(name.as_str()) else {
            continue;
        };
        if matches!(agg.agg, AggregationVariants::Filter(_))
            && let Some(query) = def.get("filter")
        {
            let compiled = CompiledFilter {
                query: Some(Arc::from(compile(query)?)),
            };
            agg.agg = AggregationVariants::Filter(FilterAggregation::new_with_builder(Box::new(compiled)));
        }
        if let Some(sub) = sub_aggs(def) {
            attach_filters(&mut agg.sub_aggregation, sub, compile)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn placeholders_replace_nested_filter_bodies_only() {
        let aggs = json!({
            "hidden": {
                "filter": {"term": {"cost_hidden": true}},
                "aggs": {
                    "inner": {"filter": {"exists": {"field": "x"}}},
                    "n": {"cardinality": {"field": "director_id"}}
                }
            },
            "plain": {"terms": {"field": "genre"}}
        });
        assert!(has_filters(&aggs));
        assert!(!has_filters(&json!({"plain": {"terms": {"field": "genre"}}})));
        let out = placeholder_filters(&aggs);
        assert_eq!(out["hidden"]["filter"], json!({"type": PLACEHOLDER_TYPE}));
        assert_eq!(out["hidden"]["aggs"]["inner"]["filter"], json!({"type": PLACEHOLDER_TYPE}));
        assert_eq!(out["hidden"]["aggs"]["n"], aggs["hidden"]["aggs"]["n"]);
        assert_eq!(out["plain"], aggs["plain"]);
        // The placeholder parses as a tantivy aggregation.
        let parsed: Aggregations = serde_json::from_value(out).unwrap();
        assert!(matches!(parsed["hidden"].agg, AggregationVariants::Filter(_)));
    }
}
