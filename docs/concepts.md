# Concepts

This page explains the mental model behind `specialweek`. Reading it once will make every other part of the library obvious.

---

## Nodes are stateless templates

A node is a description of work; not a running process and not a container for state. The same `HTTP` node object can be invoked hundreds of times in a single `Graph.run()` call, each time with different input values and producing different results.

Every node has a `node_id` (a label used in provenance chains) and a `depends_on` list that names the nodes it reads from. That list is all the wiring the graph ever needs.

```python
source     = Source({"user_id": "1"})
fetch_user = HTTP("fetch_user", url="…/users/${user_id}", depends_on=[source])
fetch_posts = HTTP("fetch_posts", url="…/users/${user_id}/posts", depends_on=[fetch_user])
```

---

## Results carry the data

When a node runs it produces one or more `Result` objects. A `Result` holds:

- **`value`** - the data produced (usually a dict, but any type works).
- **`node_id`** - which node produced it.
- **`parents`** - the `Result` objects that were fed into this node to produce it.

The `parents` chain is how provenance is tracked. You never construct `Result` yourself in normal use; nodes return them from `run()`.

---

## Fan-out: returning a list means parallel branches

The central execution rule is simple:

> **Every element in a node's output list becomes an independent result, and each is fed separately to every downstream node.**

Returning a single-element list is the default (one result in, one result out). Returning a longer list fans out:

```python
# This Transform receives one dict and returns three.
# Every downstream node will be called three times; once per tag.
split_tags = Transform(
    "tags",
    fn=lambda v: [{"tag": t} for t in v["tags"]],
    depends_on=[fetch_post],
)
```

Fan-out applies to every node type. An `HTTP` node whose `extract` returns a list fans out. A `Source` with multiple items fans out before the pipeline even starts.

---

## Fan-in: multiple `depends_on` means cross-product execution

When a node lists more than one upstream, it runs once **per combination** of results from those upstreams.

```
source_x produces: [{"x": 2}, {"x": 3}]
source_y produces: [{"y": 10}, {"y": 20}]

multiply depends_on=[source_x, source_y]
→ runs 4 times: (x=2,y=10), (x=2,y=20), (x=3,y=10), (x=3,y=20)
```

Each invocation receives a single flat dict merged from one result per upstream. The node has no awareness that it's one of N concurrent invocations; it just sees its input dict and returns a list.

This is the right model for "validate all permutations", "score every (user, item) pair", or any pipeline step that needs to consider combinations across independent upstream streams.

---

## The input dict is always flat

However many upstreams a node has, it always receives a single flat `dict` as `value`. The `Graph` builds this dict by merging all upstream results according to the node's declared mappings.

Keys that don't conflict pass through under their original name. Keys that conflict across upstreams are auto-namespaced as `{upstream_node_id}__{key}`. Explicit mappings in `depends_on` let you rename keys before the merge, which resolves conflicts cleanly.

See [I/O Mapping](io-mapping.md) for the full rules.

---

## Graphs discover topology and validate up front

`Graph` takes the *terminal* nodes (the ones nothing else depends on) and walks `depends_on` chains backwards to find every node in the pipeline.

```python
# Only the terminal is passed; Graph finds source and fetch_user automatically.
graph = Graph(fetch_posts, workers=20)
```

At construction time, `Graph` validates that there are no cycles. Execution doesn't start until `await graph.run()`.

---

## Workers cap total concurrency

`workers=N` limits how many `node.run()` calls can be active at the same time across the **entire** graph; not per-node, not per-pipeline, but globally. This is the right lever when you need to be polite to external APIs or stay within a connection pool budget.

Individual `HTTP` nodes also accept `concurrency=N`, which is a second, narrower cap specific to that node.

---

## Execution is wave-based

Internally, `Graph.run()` runs nodes in *waves*: each wave is the set of nodes whose every upstream has already finished. Within a wave, all nodes run concurrently (subject to the worker cap). The next wave starts only when every node in the current wave has finished producing all of its results.

This means two nodes at the same depth in the dependency graph always run in parallel, while a node that depends on both waits for both.
