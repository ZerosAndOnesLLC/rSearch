//! Index aliases on the request path: the cached alias map, and the
//! OpenSearch index-expression expansion that resolves names, globs,
//! `_all`, exclusions and aliases (with their filters) to streams.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use rsearch_metastore::{AliasRecord, glob_matches};
use serde_json::{Value, json};

use crate::state::AppState;

/// Every alias, grouped by name. Each group is ordered by index name.
#[derive(Debug, Default)]
pub struct AliasMap {
    by_alias: BTreeMap<String, Vec<AliasRecord>>,
}

impl AliasMap {
    pub fn from_records(records: Vec<AliasRecord>) -> Self {
        let mut by_alias: BTreeMap<String, Vec<AliasRecord>> = BTreeMap::new();
        for record in records {
            by_alias.entry(record.alias.clone()).or_default().push(record);
        }
        for group in by_alias.values_mut() {
            group.sort_by(|a, b| a.index.cmp(&b.index));
        }
        Self { by_alias }
    }

    pub fn is_empty(&self) -> bool {
        self.by_alias.is_empty()
    }

    /// The indices behind `alias`, or None when it is not an alias.
    pub fn get(&self, alias: &str) -> Option<&[AliasRecord]> {
        self.by_alias.get(alias).map(Vec::as_slice)
    }

    /// Every (alias, index) record, ordered by alias then index.
    pub fn records(&self) -> impl Iterator<Item = &AliasRecord> {
        self.by_alias.values().flatten()
    }

    /// The aliases of one index, ordered by alias name.
    pub fn of_index<'a>(&'a self, index: &'a str) -> impl Iterator<Item = &'a AliasRecord> + 'a {
        self.records().filter(move |r| r.index == index)
    }

    /// Where a write addressed to `name` lands: `None` when `name` is not
    /// an alias (it is the index itself), else the alias's write index —
    /// the one flagged `is_write_index`, or its only index unless that one
    /// is flagged `false` — or OpenSearch's error reason.
    pub fn write_index(&self, name: &str) -> Option<Result<String, String>> {
        let group = self.get(name)?;
        let flagged = group.iter().find(|r| r.props.is_write_index == Some(true));
        let only = match group {
            [one] if one.props.is_write_index != Some(false) => Some(one),
            _ => None,
        };
        Some(match flagged.or(only) {
            Some(record) => Ok(record.index.clone()),
            None => Err(format!(
                "no write index is defined for alias [{name}]. The write index may be \
                 explicitly disabled using is_write_index=false or the alias points to \
                 multiple indices without one being designated as a write index"
            )),
        })
    }

    /// Where a single-document read addressed to `name` goes: `None` when
    /// `name` is not an alias, else its one index or OpenSearch's error
    /// reason for an alias over several.
    pub fn single_index(&self, name: &str) -> Option<Result<String, String>> {
        let group = self.get(name)?;
        Some(match group {
            [one] => Ok(one.index.clone()),
            many => Err(format!(
                "alias [{name}] has more than one index associated with it [{}], \
                 can't execute a single index op",
                many.iter().map(|r| r.index.as_str()).collect::<Vec<_>>().join(", ")
            )),
        })
    }
}

impl AppState {
    /// The alias map, re-read only after this node applied an alias
    /// change (the metastore's alias generation moved).
    pub async fn cached_aliases(&self) -> Result<Arc<AliasMap>, rsearch_metastore::MetastoreError> {
        // Generation first, then the data: a change landing in between
        // leaves an entry tagged older than its data, which only costs
        // one extra re-read.
        let generation = self.metastore.alias_generation();
        if let Some((cached, map)) = self.aliases.lock().unwrap().as_ref()
            && *cached == generation
        {
            return Ok(map.clone());
        }
        let map = Arc::new(AliasMap::from_records(self.metastore.list_aliases().await?));
        *self.aliases.lock().unwrap() = Some((generation, map.clone()));
        Ok(map)
    }
}

/// An index expression resolved to streams.
#[derive(Debug, Default, PartialEq)]
pub struct Resolved {
    /// Stream names in expression order, without duplicates. A plain name
    /// that is neither a stream nor an alias is kept (the search reports
    /// it as 404 unless `ignore_unavailable`).
    pub streams: Vec<String>,
    /// Alias filters for streams reached only through filtered aliases.
    pub filters: HashMap<String, Value>,
}

/// How a stream was reached so far.
enum Reach {
    /// Directly, or through an alias without a filter: no filter applies.
    Unfiltered,
    /// Only through filtered aliases: any of their filters admits a doc.
    Filters(Vec<Value>),
}

/// Expand an index expression, as OpenSearch does: a comma list of
/// names, aliases and globs; `_all`/`*`/empty for every index; and
/// `-pattern` entries, after a wildcard, removing the indices that
/// earlier entries matched. A glob matches index names and (non-hidden)
/// alias names. A stream reached directly is unfiltered; one reached only
/// through filtered aliases gets the OR of their filters.
pub fn expand_index_expression(parts: &[&str], all: &[String], aliases: &AliasMap) -> Resolved {
    let mut order: Vec<String> = Vec::new();
    let mut reach: HashMap<String, Reach> = HashMap::new();
    fn add(order: &mut Vec<String>, reach: &mut HashMap<String, Reach>, name: &str, filter: Option<&Value>) {
        match reach.get_mut(name) {
            None => {
                order.push(name.to_string());
                let state = match filter {
                    Some(f) => Reach::Filters(vec![f.clone()]),
                    None => Reach::Unfiltered,
                };
                reach.insert(name.to_string(), state);
            }
            Some(Reach::Unfiltered) => {}
            Some(state @ Reach::Filters(_)) => match filter {
                None => *state = Reach::Unfiltered,
                Some(f) => {
                    if let Reach::Filters(list) = state
                        && !list.contains(f)
                    {
                        list.push(f.clone());
                    }
                }
            },
        }
    }
    let add_alias = |order: &mut Vec<String>, reach: &mut HashMap<String, Reach>, records: &[AliasRecord]| {
        for record in records {
            add(order, reach, &record.index, record.props.filter.as_ref());
        }
    };
    if parts.is_empty() {
        for name in all {
            add(&mut order, &mut reach, name, None);
        }
    }
    let mut wildcard_seen = false;
    for part in parts {
        if let Some(excluded) = part.strip_prefix('-')
            && wildcard_seen
        {
            order.retain(|name| !glob_matches(excluded, name));
            reach.retain(|name, _| !glob_matches(excluded, name));
        } else if *part == "_all" || part.contains('*') {
            wildcard_seen = true;
            let pattern = if *part == "_all" { "*" } else { part };
            for name in all.iter().filter(|n| glob_matches(pattern, n)) {
                add(&mut order, &mut reach, name, None);
            }
            // `_all`/`*` already named every index directly, so alias
            // filters could never narrow anything.
            if pattern != "*" {
                for (alias, records) in &aliases.by_alias {
                    let hidden = records.iter().any(|r| r.props.is_hidden == Some(true));
                    if !hidden && glob_matches(pattern, alias) {
                        add_alias(&mut order, &mut reach, records);
                    }
                }
            }
        } else if let Some(records) = aliases.get(part) {
            add_alias(&mut order, &mut reach, records);
        } else {
            add(&mut order, &mut reach, part, None);
        }
    }
    let filters = reach
        .into_iter()
        .filter_map(|(name, state)| match state {
            Reach::Unfiltered => None,
            Reach::Filters(mut list) if list.len() == 1 => list.pop().map(|f| (name, f)),
            Reach::Filters(list) => Some((name, json!({"bool": {"should": list, "minimum_should_match": 1}}))),
        })
        .collect();
    Resolved { streams: order, filters }
}

/// [`expand_index_expression`] against the live streams and aliases.
pub async fn resolve_index_names(state: &AppState, expression: &str) -> Result<Resolved, String> {
    let expression = expression.trim();
    let parts: Vec<&str> = expression
        .split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .collect();
    let needs_listing = parts.is_empty()
        || parts
            .iter()
            .any(|p| *p == "_all" || p.contains('*') || p.starts_with('-'));
    let all: Arc<Vec<String>> = if needs_listing {
        state.cached_stream_names().await.map_err(|e| e.to_string())?
    } else {
        Arc::new(Vec::new())
    };
    let aliases = state.cached_aliases().await.map_err(|e| e.to_string())?;
    Ok(expand_index_expression(&parts, &all, &aliases))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsearch_metastore::AliasProps;

    fn record(alias: &str, index: &str, filter: Option<Value>) -> AliasRecord {
        AliasRecord {
            alias: alias.into(),
            index: index.into(),
            props: AliasProps {
                filter,
                ..Default::default()
            },
        }
    }

    fn expand_with(expression: &str, aliases: &AliasMap) -> Resolved {
        let all: Vec<String> = ["logs-a", "logs-b", "metrics", "rsearch-audit"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let parts: Vec<&str> = expression
            .split(',')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .collect();
        expand_index_expression(&parts, &all, aliases)
    }

    fn expand(expression: &str) -> Vec<String> {
        expand_with(expression, &AliasMap::default()).streams
    }

    #[test]
    fn expands_like_opensearch() {
        assert_eq!(expand(""), ["logs-a", "logs-b", "metrics", "rsearch-audit"]);
        assert_eq!(expand("_all"), expand(""));
        assert_eq!(expand("*"), expand(""));
        assert_eq!(expand("logs-*"), ["logs-a", "logs-b"]);
        assert_eq!(expand("metrics,logs-*"), ["metrics", "logs-a", "logs-b"]);
        // A plain name is kept as given; the search decides if it is a 404.
        assert_eq!(expand("nope,metrics"), ["nope", "metrics"]);
        // A glob matching nothing contributes nothing.
        assert!(expand("zzz*").is_empty());
        // Exclusions remove what earlier wildcards matched...
        assert_eq!(expand("*,-logs-*"), ["metrics", "rsearch-audit"]);
        assert_eq!(expand("logs-a,logs-*"), ["logs-a", "logs-b"]);
        // ...and are plain names when no wildcard came before (OpenSearch
        // then reports `-x` as a missing index).
        assert_eq!(expand("-odd"), ["-odd"]);
        assert_eq!(expand("metrics,-metrics"), ["metrics", "-metrics"]);
    }

    #[test]
    fn aliases_expand_with_their_filters() {
        let f = json!({"term": {"k": "v"}});
        let g = json!({"term": {"k": "w"}});
        let aliases = AliasMap::from_records(vec![
            record("both", "logs-a", None),
            record("both", "logs-b", Some(f.clone())),
            record("fa", "logs-a", Some(f.clone())),
            record("ga", "logs-a", Some(g.clone())),
        ]);
        let r = expand_with("both", &aliases);
        assert_eq!(r.streams, ["logs-a", "logs-b"]);
        assert_eq!(r.filters, HashMap::from([("logs-b".to_string(), f.clone())]));
        // Reached directly as well: the filter no longer applies.
        let r = expand_with("fa,logs-a", &aliases);
        assert_eq!(r.streams, ["logs-a"]);
        assert!(r.filters.is_empty());
        // Two filtered aliases: either filter admits a document.
        let r = expand_with("fa,ga", &aliases);
        assert_eq!(
            r.filters["logs-a"],
            json!({"bool": {"should": [f.clone(), g], "minimum_should_match": 1}})
        );
        // A glob matches alias names too; `*` is every index, unfiltered.
        let r = expand_with("f*", &aliases);
        assert_eq!(r.streams, ["logs-a"]);
        assert_eq!(r.filters["logs-a"], f);
        assert!(expand_with("*", &aliases).filters.is_empty());
        // Exclusions apply to index names, not alias names.
        assert_eq!(expand_with("logs-*,-both", &aliases).streams, ["logs-a", "logs-b"]);
    }

    #[test]
    fn write_and_single_index() {
        let mut w = record("w", "logs-b", None);
        w.props.is_write_index = Some(true);
        let mut off = record("off", "logs-a", None);
        off.props.is_write_index = Some(false);
        let aliases = AliasMap::from_records(vec![
            record("w", "logs-a", None),
            w,
            record("one", "metrics", None),
            off,
        ]);
        assert_eq!(aliases.write_index("metrics"), None);
        assert_eq!(aliases.write_index("w"), Some(Ok("logs-b".into())));
        assert_eq!(aliases.write_index("one"), Some(Ok("metrics".into())));
        assert!(matches!(aliases.write_index("off"), Some(Err(_))));
        assert_eq!(aliases.single_index("one"), Some(Ok("metrics".into())));
        assert_eq!(
            aliases.single_index("w"),
            Some(Err("alias [w] has more than one index associated with it [logs-a, logs-b], \
                      can't execute a single index op"
                .into()))
        );
    }
}
