# Nodes

- [Source](#source)
- [HTTP](#http)
- [Transform](#transform)
- [Custom nodes](#custom-nodes)
- [The `run()` contract](#the-run-contract)

---

## Source

```python
Source(*items, node_id="source")
```

Seeds the graph with one or more initial values. Each positional argument becomes a separate `Result` that fans out through the entire downstream pipeline independently and concurrently.

`Source` has no `depends_on`; it is always a root node.

| Parameter | Type | Description |
|-----------|------|-------------|
| `*items` | `Any` | One or more seed values. Typically dicts, but any type works. |
| `node_id` | `str` | Label shown in provenance chains. Default: `"source"`. |

### Examples

```python
# Single item: one pipeline
source = Source({"user_id": "42"})

# Multiple items: three independent pipelines run concurrently
source = Source({"id": "2630"}, {"id": "2631"}, {"id": "2632"})

# Programmatic fan-out from a list
source = Source(*[{"id": str(i)} for i in range(2630, 2650)])

# Named source (useful when two Source nodes appear in the same graph)
users   = Source({"user_id": "1"}, {"user_id": "2"}, node_id="users")
configs = Source({"env": "prod"}, node_id="config")
```

---

## HTTP

```python
HTTP(node_id, url, *, method, body, headers, extract,
     on_error, fallback, retries, retry_delay, concurrency, depends_on)
```

Makes one HTTP request per incoming value dict. URL (and optional body) templates are filled with `${variable}` substitution from the merged input dict. If the response (after optional extraction) is a list, every element fans out as its own result.

All HTTP nodes in a single `Graph.run()` call share one `aiohttp.ClientSession` for connection reuse.

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `node_id` | `str` | - | Label shown in provenance chains. |
| `url` | `str` | - | URL template. Use `${var}` for substitution. |
| `method` | `str` | `"GET"` | HTTP method. |
| `body` | `str \| None` | `None` | Body template string. Filled with `${var}` substitution, then sent as JSON. |
| `headers` | `dict \| None` | `None` | Static request headers. |
| `extract` | `callable \| str \| None` | `None` | Applied to the raw JSON response. A callable receives the response and returns the node's output value. A string is interpreted as a JSONPath expression (requires `jsonpath-ng`). Omit to use the raw response as-is. Return a list to fan out. |
| `on_error` | `dict[int, callable] \| None` | `None` | Maps HTTP status codes to handler callables. Each callable receives the input values dict and its return value becomes the node's output. |
| `fallback` | `Any` | `None` | Emitted if the request fails and no `on_error` handler applies. `None` re-raises the exception. |
| `retries` | `int` | `3` | Number of attempts before giving up. |
| `retry_delay` | `float` | `1.0` | Base delay in seconds between retries, multiplied by the attempt number. |
| `concurrency` | `int \| None` | `None` | Cap on simultaneous in-flight requests *from this node*. Useful for polite API use independent of the global `workers` limit. |
| `depends_on` | `list` | `None` | Upstream nodes. See [I/O Mapping](io-mapping.md). |

### URL and body templates

`${variable}` placeholders are filled from the merged input dict. The variable name must be an exact key in the dict.

```python
# Simple substitution
HTTP("fetch_user", url="https://api.example.com/users/${user_id}", depends_on=[source])

# Multiple variables
HTTP("search", url="https://api.example.com/${version}/search?q=${query}&page=${page}",
     depends_on=[source])

# Body template (sent as JSON after substitution)
HTTP(
    "create_item",
    url="https://api.example.com/items",
    method="POST",
    body='{"name": "${name}", "owner": "${user_id}"}',
    depends_on=[source],
)
```

If a key name is auto-namespaced due to a conflict (see [I/O Mapping](io-mapping.md)), use the namespaced form in the template: `${fetch_user__id}`.

### Extracting from responses

```python
# Use the raw response dict as-is (default)
HTTP("fetch", url="…", depends_on=[source])

# Extract a specific field
HTTP("fetch", url="…",
     extract=lambda r: {"title": r["safe_title"], "num": r["num"]},
     depends_on=[source])

# Fan-out: response is a list of items
HTTP("fetch_posts", url="…/users/${user_id}/posts",
     extract=lambda r: r,
     depends_on=[fetch_user])

# JSONPath (requires jsonpath-ng)
HTTP("fetch", url="…", extract="$.data[*].id", depends_on=[source])

# JSONPath that returns a single value
HTTP("fetch", url="…", extract="$.user.name", depends_on=[source])
```

### Error handling

```python
HTTP(
    "fetch",
    url="…/${id}",
    on_error={
        404: lambda v: {"id": v["id"], "status": "not_found"},
        429: lambda v: {"id": v["id"], "status": "rate_limited"},
    },
    fallback={"status": "error"},   # catch-all for network failures and unhandled codes
    retries=3,
    retry_delay=2.0,
    depends_on=[source],
)
```

`on_error` handlers fire on specific HTTP status codes and short-circuit retries; the return value is used directly as the node's output. `fallback` fires when the request fails entirely (network error, or an unhandled 4xx/5xx after all retries). `None` (default) lets the exception propagate.

429 responses are handled automatically: the node reads the `Retry-After` header (falling back to `retry_delay`) and waits before the next attempt, regardless of whether a `429` handler is provided.

---

## Transform

```python
Transform(node_id, fn, depends_on=None)
```

Applies a Python function to the merged input dict. If the function returns a list, every element fans out.

| Parameter | Type | Description |
|-----------|------|-------------|
| `node_id` | `str` | Label shown in provenance chains. |
| `fn` | `callable` | Receives the merged input `dict` and returns either a single value (one downstream result) or a list (fan-out). |
| `depends_on` | `list` | Upstream nodes. See [I/O Mapping](io-mapping.md). |

### Examples

```python
# Reshape a dict
Transform(
    "word",
    fn=lambda v: {"word": v["title"].split()[0].lower()},
    depends_on=[fetch_comic],
)

# Fan-out: split one result into many
Transform(
    "tags",
    fn=lambda v: [{"tag": t} for t in v["tags"]],
    depends_on=[fetch_post],
)

# Discard results that don't match a condition (return empty list)
Transform(
    "filter_active",
    fn=lambda v: [v] if v["status"] == "active" else [],
    depends_on=[fetch_user],
)

# Fan-in: combine values from two upstreams
Transform(
    "score",
    fn=lambda v: {"score": v["rating"] * v["weight"]},
    depends_on=[fetch_ratings, fetch_weights],
)
```

---

## Custom nodes

Subclass `Node` and implement `async run(self, value, parents)`. The method receives the merged input dict and the list of parent `Result` objects, and must return a list of `Result` objects.

```python
from specialweek import Node, Result

class ClassifyNode(Node):
    def __init__(self, node_id, model, depends_on=None):
        super().__init__(node_id, depends_on)
        self.model = model

    async def run(self, value: dict, parents: list[Result]) -> list[Result]:
        label = await self.model.predict(value["text"])
        return [Result({"text": value["text"], "label": label}, self.node_id, parents)]
```

Key rules:

1. **Always call `super().__init__(node_id, depends_on)`** so the wiring is registered.
2. **Always return a list.** An empty list drops the result; a multi-element list fans out.
3. **Pass `parents` to every `Result` you create** so provenance is preserved.
4. **Keep nodes stateless.** `run()` may be called many times concurrently; do not store per-invocation state on `self`.

### Async work

`run()` is a coroutine; you can `await` anything inside it:

```python
class EnrichNode(Node):
    async def run(self, value: dict, parents: list[Result]) -> list[Result]:
        async with aiohttp.ClientSession() as s:
            async with s.get(f"https://internal/enrich/{value['id']}") as r:
                extra = await r.json()
        return [Result({**value, **extra}, self.node_id, parents)]
```

### Filtering

Return an empty list to suppress a result:

```python
class ActiveOnlyNode(Node):
    async def run(self, value: dict, parents: list[Result]) -> list[Result]:
        if value.get("active"):
            return [Result(value, self.node_id, parents)]
        return []
```

---

## The `run()` contract

```python
async def run(self, value: dict, parents: list[Result]) -> list[Result]
```

| Argument | What it contains |
|----------|-----------------|
| `value` | Merged flat dict from all upstream results. For a single upstream, this is that result's value (coerced to a dict if it was a primitive). For multiple upstreams, it's the merged dict from one result per upstream in this cross-product combination. See [I/O Mapping](io-mapping.md) for merge rules. |
| `parents` | One `Result` per upstream, in the same order as `depends_on`. Pass this list to every `Result` you construct to maintain the provenance chain. |

The return value is always `list[Result]`. Every element fans out independently. Return `[]` to drop the result, `[single]` for normal passthrough, `[a, b, c]` to split into three downstream branches.
