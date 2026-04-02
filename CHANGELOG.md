# Changelog

## 0.1.0 - 2026-04-02

Initial release.

### Added
- `Source`, `HTTP`, `Transform` built-in node types
- `Graph` with wave-based concurrent execution and optional `workers` cap
- Fan-out: any node returning a list spawns independent downstream branches
- Fan-in: nodes with multiple `depends_on` entries run once per cross-product combination
- Auto-namespacing of conflicting input keys as `{upstream_node_id}__{key}`
- Explicit key renaming via `depends_on=[(node, {"local": "upstream"})]`
- `Result.provenance`: full topologically-ordered ancestor chain on every result
- Shared `aiohttp.ClientSession` across all HTTP nodes in a single `run()` call
- JSONPath extraction support in `HTTP` (optional dep: `specialweek[jsonpath]`)
- Retry logic and per-status error handlers on `HTTP`
