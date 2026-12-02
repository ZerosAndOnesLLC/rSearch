#![warn(missing_docs)]
//! Search path: OpenSearch query-DSL subset translated onto Tantivy,
//! executed across published splits, merged into ES-shaped responses.

mod date_aggs;
mod error;
mod executor;
mod filter_agg;
pub mod logql;
mod query_dsl;
mod sort;

pub use error::{SearchError, SearchResult};
pub use executor::{FoundDocument, SearchAfter, SearchRequest, SearchService};
pub use query_dsl::{extract_time_bounds, rewrite_agg_fields, translate_query};
pub use sort::{SortField, SortSpec, SortType, SortValue};
