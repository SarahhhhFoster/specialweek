# Provenance

Every `Result` knows where it came from: not just the immediate upstream, but the entire chain back to the source. This page explains the `Result` class, how provenance is stored, and how to use it.

---

## The `Result` class

```python
@dataclass-like
class Result:
    value:   Any           # the data this node produced
    node_id: str           # which node produced it
    parents: list[Result]  # the Results that were inputs to this node
```

You receive `Result` objects from `Graph.run()`. In custom nodes, you construct them yourself and pass `parents` through so the chain stays intact.

---

## The `.provenance` property

```python
result.provenance  # list[dict[str, Any]]
```

Returns an ordered list of `{"node": <node_id>, "value": <value>}` dicts, from the earliest ancestor to this result itself. The list is computed lazily and cached.

### Simple linear chain

```python
source     = Source({"id": "2630"})
fetch      = HTTP("xkcd", url="…/${id}/info.0.json",
                  extract=lambda r: {"id": r["num"], "title": r["safe_title"]},
                  depends_on=[source])
word       = Transform("word", fn=lambda v: {"word": v["title"].split()[0].lower()},
                       depends_on=[fetch])
define     = HTTP("dict", url="…/en/${word}",
                  extract=lambda r: r[0]["meanings"][0]["definitions"][0]["definition"],
                  depends_on=[word])

results = await Graph(define).run()
results[0].provenance
# [
#   {"node": "source", "value": {"id": "2630"}},
#   {"node": "xkcd",   "value": {"id": 2630, "title": "Voting Software"}},
#   {"node": "word",   "value": {"word": "voting", "title": "Voting Software", "id": 2630}},
#   {"node": "dict",   "value": "the action of voting"},
# ]
```

Each step shows exactly what value that node produced on the path that led to this particular result.

### Indexing into provenance

Because the list is ordered oldest-first and every pipeline starts with a `Source`, a common pattern is to index from the front:

```python
result.provenance[0]  # the source input
result.provenance[1]  # the first HTTP response
result.provenance[-1] # this result itself (same as result.value, but in the dict form)
```

Or iterate with meaning:

```python
for step in result.provenance:
    print(f"[{step['node']}] produced: {step['value']}")
```

---

## Fan-out provenance

When a node fans out (returns multiple results), each result carries the same parent but a different `value`:

```python
# fetch_user produces {"user_id": "1", "name": "Alice"}
# fetch_posts returns a list of 10 posts → 10 results

for post_result in results:
    user_step = post_result.provenance[1]   # the fetch_user result
    print(f"{user_step['value']['name']}: {post_result.value['title']}")
```

Every post result shares the same `user` ancestor in its provenance, so you can always trace back to find which user a post belongs to.

---

## Fan-in provenance

When a node has multiple upstreams, its `parents` list contains one `Result` per upstream. The `.provenance` property does a depth-first traversal of the full ancestor DAG, deduplicating nodes that appear in multiple branches, and returns a flat list.

```python
source_x = Source({"x": 3}, node_id="xs")
source_y = Source({"y": 7}, node_id="ys")
mul      = Transform("mul", fn=lambda v: {"result": v["x"] * v["y"]},
                     depends_on=[source_x, source_y])

results = await Graph(mul).run()
results[0].provenance
# [
#   {"node": "xs",  "value": {"x": 3}},
#   {"node": "ys",  "value": {"y": 7}},
#   {"node": "mul", "value": {"result": 21}},
# ]
```

Both source branches appear, then the fan-in node. The order within the provenance list follows the order the `parents` were visited, depth-first.

---

## Using provenance in practice

### Sorting results

Results return in completion order. Sort them using provenance to get a deterministic order:

```python
results.sort(key=lambda r: r.provenance[0]["value"]["id"])
```

### Labelling output with context from earlier nodes

```python
for r in results:
    source_input = r.provenance[0]["value"]
    print(f"Comic #{source_input['id']}: {r.value}")
```

### Debugging unexpected values

If a result is wrong, print its full provenance to see what each step actually produced:

```python
for step in bad_result.provenance:
    print(f"[{step['node']}] {step['value']}")
```

### Filtering by origin

When multiple `Source` items feed the same pipeline, filter results by their source:

```python
user_1_results = [
    r for r in results
    if r.provenance[0]["value"].get("user_id") == "1"
]
```

---

## Provenance in custom nodes

When you write a custom node, pass `parents` to every `Result` you create:

```python
class MyNode(Node):
    async def run(self, value: dict, parents: list[Result]) -> list[Result]:
        output = do_work(value)
        return [Result(output, self.node_id, parents)]  # ← pass parents
```

If you forget `parents` (or pass `[]`), the provenance chain is broken at that node; downstream results will show this node as a root with no ancestors.
