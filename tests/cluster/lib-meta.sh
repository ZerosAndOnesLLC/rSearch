# Read a running node's embedded metastore replica (no database to query).
# Source this file; set META_TOKEN to the cluster.internal_token the nodes
# run with. Rows come from GET /_rsearch/internal/debug/{dump,get}; keys are
# rendered with string parts terminated by \x00\x01.

meta_dump() { # base_url table
  curl -sf -H "x-rsearch-internal-token: $META_TOKEN" "$1/_rsearch/internal/debug/dump?table=$2"
}

meta_get() { # base_url table key -> value JSON (empty when absent)
  curl -sf -H "x-rsearch-internal-token: $META_TOKEN" \
    "$1/_rsearch/internal/debug/get?table=$2&key=$(jq -rn --arg k "$3" '$k|@uri')" || true
}

meta_count() { # base_url table [jq filter over a row] -> matching row count
  meta_dump "$1" "$2" | jq -s "[.[] | select(${3:-true})] | length"
}

meta_stream_id() { # base_url stream_name -> id (empty when absent)
  meta_get "$1" streams_by_name "$2"
}

# Placement rows as "node<TAB>key" lines.
meta_locations() { # base_url
  meta_dump "$1" locations_by_node | jq -r '.key | split("\\x00\\x01") | "\(.[0])\t\(.[1])"'
}

# Published splits with fewer than `factor` recorded copies among `nodes`.
meta_under_held() { # base_url factor node...
  local base=$1 factor=$2; shift 2
  local nodes; nodes=$(printf '%s\n' "$@" | jq -R . | jq -sc .)
  local held; held=$(meta_dump "$base" locations_by_node \
    | jq -sc --argjson nodes "$nodes" '[.[] | .key | split("\\x00\\x01") | select(.[0] as $n | $nodes | index($n)) | .[1]]')
  meta_dump "$base" splits | jq -s --argjson held "$held" --argjson f "$factor" \
    '[.[] | select(.value.state == "published") | .value.storage_key as $k
      | select(([$held[] | select(. == $k)] | length) < $f)] | length'
}
