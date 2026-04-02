# Graph

`Graph` is the execution engine. It takes the terminal nodes of your pipeline, discovers the full topology, validates it, and runs everything.

---

## Construction

```python
Graph(*terminals, workers=None)
```

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `*terminals` | `Node` | - | The end node(s) of your pipeline; the nodes that nothing else depends on. |
| `workers` | `int \| None` | `None` | Maximum concurrent `node.run()` calls across the entire graph. `None` means unlimited. |

`Graph.__init__` does real work: it walks the `depends_on` chains to discover every node, checks for cycles, and stores a snapshot of the topology. The graph is fully wired and validated before `run()` is called.

---

## Topology discovery

You only pass the *terminal* nodes: the ones at the end of your pipeline. `Graph` discovers all ancestors by recursively following each node's `depends_on` list.

```python
source      = Source({"user_id": "1"})
fetch_user  = HTTP("fetch_user",  url="…", depends_on=[source])
fetch_posts = HTTP("fetch_posts", url="…", depends_on=[fetch_user])
analyze     = Transform("analyze", fn=…,  depends_on=[fetch_posts])

# Only pass the terminal. Graph finds source, fetch_user, and fetch_posts automatically.
graph = Graph(analyze, workers=10)
```

### Multiple terminals

Pass multiple terminals when you have independent pipelines that should share a single run; they'll execute concurrently and return a combined result list.

```python
graph = Graph(pipeline_a_terminal, pipeline_b_terminal, workers=20)
results = await graph.run()
# results contains the outputs of both pipelines
```

---

## Validation

`Graph.__init__` raises immediately if the topology is invalid:

- **`CycleError`**: a node's `depends_on` chain eventually points back to itself.

Other issues (wrong key names in templates, missing upstream outputs) surface at runtime during `run()` with descriptive errors that name the node and show what keys were available.

---

## Running

```python
results: list[Result] = await graph.run()
```

`run()` is a coroutine and must be awaited. It returns the `Result` objects produced by all terminal nodes. Results from non-terminal nodes are accessible only through the provenance chains of the terminal results.

### Simple script usage

```python
import asyncio
results = asyncio.run(Graph(terminal, workers=20).run())
```

---

## Execution model

Internally, `run()` proceeds in *waves*:

1. **Find ready nodes**: all nodes whose every upstream has completed.
2. **Run the wave**: all ready nodes execute concurrently, respecting the `workers` cap.
3. **Collect results**: each node's output list is stored.
4. **Repeat** until all nodes have run.

Within a wave, fan-in nodes expand into one job per cross-product combination of their upstream results. All jobs in a wave (across all nodes) run under the same `asyncio.Semaphore(workers)`, so the cap is truly global.

### What "completed" means

A node is complete when all of its invocations have finished, including all the fan-out branches it spawned. A fan-in node waits for the complete result set from every upstream, not just the first result from each.

---

## The `workers` parameter

`workers=N` wraps every `node.run()` call in a shared `asyncio.Semaphore`. This is the right lever when:

- You're calling external APIs that have rate limits.
- You're running in an environment with a limited number of open connections.
- You want predictable memory usage when fan-out is large.

```python
# 20 comics fan out, but at most 10 node.run() calls are active at once
Graph(define, workers=10)
```

Individual `HTTP` nodes also accept `concurrency=N`, which is a narrower, per-node cap. Use `concurrency` when one particular endpoint is sensitive, and `workers` as a global ceiling.

```python
define = HTTP(
    "dictionary",
    url="…/${word}",
    concurrency=5,    # at most 5 in-flight requests to this endpoint
    depends_on=[first_word],
)
graph = Graph(define, workers=20)  # global cap across the whole graph
```

---

## Shared HTTP session

All `HTTP` nodes within a single `run()` call share one `aiohttp.ClientSession`. This means:

- TCP connections are reused across requests.
- You don't pay connection setup overhead for every node invocation.
- The session is closed automatically when `run()` returns.

If a node creates its own session internally (custom node or inline `aiohttp` usage), it manages that session independently.

---

## Return value

`run()` returns a flat `list[Result]` containing the outputs of all terminal nodes, in completion order (not topological order). If you need a deterministic order, sort the results yourself:

```python
results = await graph.run()
results.sort(key=lambda r: r.provenance[0]["value"]["id"])
```

To get results from a specific terminal when multiple terminals were passed, filter by `node_id`:

```python
a_results = [r for r in results if r.node_id == terminal_a.node_id]
```
