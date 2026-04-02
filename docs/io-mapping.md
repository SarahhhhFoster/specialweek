# I/O Mapping

Each node receives a single flat `dict` built from the results of all its upstreams. This page explains exactly how that dict is assembled and how to control what lands where.

---

## The basic case: one upstream, no conflicts

When a node has one upstream that produced a dict, all of its keys pass straight through:

```python
source     = Source({"user_id": "1", "locale": "en"})
fetch_user = HTTP("fetch_user", url="…/users/${user_id}", depends_on=[source])
```

Inside `fetch_user.run()`, `value` is `{"user_id": "1", "locale": "en"}`, exactly what `source` produced.

If the upstream produced a non-dict value (a string, number, etc.), it's wrapped as `{"value": <the_value>}` so template substitution always has a dict to work with.

---

## Multiple upstreams: merging

When a node lists multiple upstreams, `Graph` computes the cross-product of their result sets and calls the node once per combination. For each combination, one result per upstream is merged into a single dict:

```python
user_src = Source({"user_id": "1", "name": "Alice"}, node_id="users")
pref_src = Source({"theme": "dark", "lang": "en"},   node_id="prefs")

# value = {"user_id": "1", "name": "Alice", "theme": "dark", "lang": "en"}
render = Transform("render", fn=lambda v: …, depends_on=[user_src, pref_src])
```

If keys don't overlap, the merge is straightforward: every key is accessible by its original name.

---

## Key conflicts: auto-namespacing

When two upstreams produce a key with the same name, specialweek keeps both copies and namespaces them as `{upstream_node_id}__{key}`. The plain key is not set, so you are never silently handed the wrong value.

```python
# fetch_user  produces: {"id": "U1", "name": "Alice"}
# fetch_order produces: {"id": "O99", "total": 42.0}

# Both produce "id" → conflict.
# value = {"fetch_user__id": "U1", "name": "Alice",
#           "fetch_order__id": "O99", "total": 42.0}

process = Transform(
    "process",
    fn=lambda v: f"user {v['fetch_user__id']} placed order {v['fetch_order__id']}",
    depends_on=[fetch_user, fetch_order],
)
```

Use `${fetch_user__id}` (double underscore) in URL templates the same way:

```python
HTTP(
    "link",
    url="https://api.example.com/users/${fetch_user__id}/orders/${fetch_order__id}",
    depends_on=[fetch_user, fetch_order],
)
```

---

## Explicit mapping: rename before the merge

Pass a `(node, mapping_dict)` tuple instead of a bare node to rename keys before they enter the merge. The mapping dict has the form `{local_name: upstream_name}`.

```python
# Rename "id" from each upstream to "user_id" and "order_id" before merging.
# No conflict, no namespacing needed.
process = Transform(
    "process",
    fn=lambda v: f"user {v['user_id']} placed order {v['order_id']}",
    depends_on=[
        (fetch_user,  {"user_id":  "id"}),
        (fetch_order, {"order_id": "id"}),
    ],
)
```

Keys not mentioned in the mapping pass through unchanged. You only need to list the ones you want to rename (or the ones that would otherwise conflict).

```python
# Only rename "id"; let "name", "email", etc. pass through as-is.
depends_on=[(fetch_user, {"user_id": "id"})]
```

---

## Mixing bare nodes and tuples

Any entry in `depends_on` can independently be a bare node or a `(node, mapping)` tuple:

```python
depends_on=[
    fetch_context,                         # all keys unchanged
    (fetch_user,  {"user_id":  "id"}),     # rename id → user_id
    (fetch_order, {"order_id": "id"}),     # rename id → order_id
]
```

---

## How the merge actually works (step by step)

Given one cross-product combination:

1. For each upstream in the combination, take its `Result.value`.
2. If the value is not a dict, wrap it as `{"value": <value>}`.
3. Apply the mapping for that upstream: rename the specified keys; leave the rest unchanged.
4. Count how many times each key name now appears across all upstreams.
5. For keys that appear once: add them to the merged dict under their (possibly renamed) name.
6. For keys that appear more than once: add each copy under `{upstream_node_id}__{key}` instead. The plain key is omitted.

The resulting dict is what the node receives as `value`.

---

## Template variable substitution

`HTTP` nodes fill `${variable}` placeholders in `url` and `body` from `value`. The variable name must match a key in the merged dict exactly, including any namespace prefix from auto-namespacing.

```python
# Plain key: no conflict
HTTP("fetch", url="…/users/${user_id}", depends_on=[source])

# Namespaced key: conflict was auto-resolved
HTTP("link", url="…/users/${fetch_user__id}/orders/${fetch_order__id}",
     depends_on=[fetch_user, fetch_order])

# Conflict resolved with explicit mapping: plain key works
HTTP("link", url="…/users/${user_id}/orders/${order_id}",
     depends_on=[(fetch_user, {"user_id": "id"}), (fetch_order, {"order_id": "id"})])
```

If a required variable is missing, `TemplateMissingVariables` is raised with the template string, the missing keys, and the keys that *are* available, making it easy to diagnose namespace issues.

---

## Choosing between auto-namespacing and explicit mapping

| Situation | Recommendation |
|-----------|---------------|
| Two upstreams, no shared keys | Bare nodes, no mapping needed. |
| Two upstreams, one shared key | Either use auto-namespaced form (`{node_id}__{key}`) in your fn/template, or add an explicit mapping to give it a clean name. |
| Many upstreams, several shared keys | Use explicit mappings throughout; it makes the node's expected inputs self-documenting. |
| You want to select a subset of keys | Use an explicit mapping listing only the keys you need; unmapped keys still pass through, so you'd need to not use them. |

There is no wrong choice: auto-namespacing is a safe fallback and explicit mapping is a clarity tool.
