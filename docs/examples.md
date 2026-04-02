# Examples

- [XKCD: 20-comic parallel pipeline](#xkcd-20-comic-parallel-pipeline)
- [JSONPlaceholder: user → posts fan-out](#jsonplaceholder-user--posts-fan-out)
- [Cross-product: scoring every pair](#cross-product-scoring-every-pair)
- [Filtering mid-pipeline](#filtering-mid-pipeline)
- [Multi-source fan-in with explicit mapping](#multi-source-fan-in-with-explicit-mapping)
- [Custom async node](#custom-async-node)

---

## XKCD: 20-comic parallel pipeline

Fetches 20 XKCD comics, extracts the first word of each title, and looks every word up in a dictionary... all concurrently. This is the canonical demo for Special Week.

The 20 comics fan out from `Source` and flow through all three stages in parallel. The `concurrency=5` cap on the dictionary node keeps requests to that API polite while the rest of the graph runs at full speed.

```python
import asyncio
import time
from specialweek import Graph, Source, HTTP, Transform

source = Source(*[{"id": str(i)} for i in range(2630, 2650)])

fetch_comic = HTTP(
    "xkcd",
    url="https://xkcd.com/${id}/info.0.json",
    extract=lambda r: {"id": r["num"], "title": r["safe_title"]},
    on_error={404: lambda _: {"id": None, "title": "(not found)"}},
    fallback={"id": None, "title": "(error)"},
    retries=2,
    retry_delay=1.0,
    depends_on=[source],
)

first_word = Transform(
    "word",
    fn=lambda v: {
        "word": v["title"].split()[0].lower() if v["title"] else "",
        "title": v["title"],
        "id": v["id"],
    },
    depends_on=[fetch_comic],
)

define = HTTP(
    "dictionary",
    url="https://api.dictionaryapi.dev/api/v2/entries/en/${word}",
    extract=lambda r: r[0]["meanings"][0]["definitions"][0]["definition"],
    on_error={404: lambda v: f'(no definition for "{v["word"]}")'},
    fallback="(error fetching definition)",
    retries=2,
    retry_delay=1.0,
    concurrency=5,
    depends_on=[first_word],
)

t0 = time.perf_counter()
results = asyncio.run(Graph(define, workers=20).run())
elapsed = time.perf_counter() - t0

results.sort(key=lambda r: r.provenance[1]["value"]["id"] or 0)

print(f"{len(results)} comics in {elapsed:.2f}s\n")
for r in results:
    comic = r.provenance[1]["value"]
    print(f"#{comic['id']:>4}  \"{comic['title']}\"")
    print(f"        {r.value}\n")
```

**What's happening:** `source` produces 20 results. All 20 flow into `fetch_comic` concurrently (capped at 20 by `workers`). Each successful response flows into `first_word` immediately, then into `define` (capped at 5 concurrent requests by `concurrency`). The whole pipeline finishes in roughly the time it takes to make two or three sequential requests.

---

## JSONPlaceholder: user → posts fan-out

Fetch a user, then fan out to retrieve every one of their posts. Each post flows independently through downstream processing.

```python
import asyncio
from specialweek import Graph, Source, HTTP, Transform

source = Source({"user_id": "1"})

fetch_user = HTTP(
    "fetch_user",
    url="https://jsonplaceholder.typicode.com/users/${user_id}",
    extract=lambda r: {
        "user_id": str(r["id"]),
        "name": r["name"],
        "username": r["username"],
    },
    depends_on=[source],
)

# Response is a list → fans out, one result per post
fetch_posts = HTTP(
    "fetch_posts",
    url="https://jsonplaceholder.typicode.com/users/${user_id}/posts",
    extract=lambda r: r,
    depends_on=[fetch_user],
)

# Each post gets its word count independently
word_count = Transform(
    "word_count",
    fn=lambda v: {**v, "words": len(v["body"].split())},
    depends_on=[fetch_posts],
)

results = asyncio.run(Graph(word_count, workers=10).run())

# Sort by post id
results.sort(key=lambda r: r.value["id"])

for r in results:
    user = r.provenance[1]["value"]   # fetch_user result
    print(f"[{user['name']}] \"{r.value['title'][:40]}\" - {r.value['words']} words")
```

**What's happening:** `fetch_user` returns one result with the user dict. `fetch_posts` receives that dict, fills `${user_id}` in the URL, and its response is a list of 10 posts. It, accordingly, fans out to 10 results. `word_count` receives each post independently, adds a `words` field, and returns it. The final `results` list has 10 items, each with a provenance chain: source → user → posts → word_count.

---

## Cross-product: scoring every pair

A node with multiple upstreams runs once per cross-product combination. This example scores every (user, item) pair from two independent sources.

```python
import asyncio
from specialweek import Graph, Source, HTTP, Transform, Node, Result

# In practice these would come from real API calls
users = Source(
    {"user_id": "u1", "profile": "casual"},
    {"user_id": "u2", "profile": "power"},
    node_id="users",
)

items = Source(
    {"item_id": "i1", "category": "basic"},
    {"item_id": "i2", "category": "advanced"},
    {"item_id": "i3", "category": "advanced"},
    node_id="items",
)

class ScoreNode(Node):
    """Scores a (user, item) pair. Drops pairs that are incompatible."""

    COMPATIBILITY = {
        ("casual",  "basic"):    0.9,
        ("casual",  "advanced"): 0.2,
        ("power",   "basic"):    0.6,
        ("power",   "advanced"): 0.95,
    }

    async def run(self, value: dict, parents: list[Result]) -> list[Result]:
        key = (value["profile"], value["category"])
        score = self.COMPATIBILITY.get(key, 0.0)

        # Drop pairs below threshold
        if score < 0.5:
            return []

        return [Result(
            {"user_id": value["user_id"], "item_id": value["item_id"], "score": score},
            self.node_id,
            parents,
        )]

scorer = ScoreNode(
    "scorer",
    depends_on=[
        (users, {"user_id": "user_id", "profile": "profile"}),
        (items, {"item_id": "item_id", "category": "category"}),
    ],
)

results = asyncio.run(Graph(scorer).run())
results.sort(key=lambda r: -r.value["score"])

print(f"{len(results)} compatible (user, item) pairs:\n")
for r in results:
    print(f"  {r.value['user_id']} × {r.value['item_id']}  score={r.value['score']}")
```

**Output:**
```
3 compatible (user, item) pairs:

  u2 × i2  score=0.95
  u2 × i3  score=0.95
  u1 × i1  score=0.9
```

**What's happening:** `users` produces 2 results; `items` produces 3. `scorer` runs 6 times (2×3 cross-product). Two pairs score below 0.5 and return `[]` (dropped). The remaining 3 results are the compatible pairs.

---

## Filtering mid-pipeline

Return an empty list from any node to drop a result and prevent it from reaching downstream nodes.

```python
import asyncio
from specialweek import Graph, Source, HTTP, Transform

source = Source(*[{"user_id": str(i)} for i in range(1, 11)])

fetch_user = HTTP(
    "user",
    url="https://jsonplaceholder.typicode.com/users/${user_id}",
    depends_on=[source],
)

# Only pass through users whose email is from a .biz domain
biz_only = Transform(
    "biz_filter",
    fn=lambda v: [v] if v["email"].endswith(".biz") else [],
    depends_on=[fetch_user],
)

fetch_todos = HTTP(
    "todos",
    url="https://jsonplaceholder.typicode.com/users/${id}/todos",
    extract=lambda r: r,   # list of todos → fan-out
    depends_on=[biz_only],
)

results = asyncio.run(Graph(fetch_todos, workers=10).run())
print(f"{len(results)} todos from .biz users")
```

**What's happening:** 10 users are fetched in parallel. The filter keeps only those with `.biz` emails (typically 2–3 out of 10 in JSONPlaceholder). The todos fetch only fires for those users, and each user's todo list fans out individually.

---

## Multi-source fan-in with explicit mapping

Two separate upstream pipelines produce results with overlapping key names. Explicit mapping gives each key a clear local name before the merge.

```python
import asyncio
from specialweek import Graph, Source, HTTP, Transform

user_source  = Source({"user_id": "1"}, node_id="user_input")
order_source = Source({"order_id": "1"}, node_id="order_input")

fetch_user = HTTP(
    "fetch_user",
    url="https://jsonplaceholder.typicode.com/users/${user_id}",
    extract=lambda r: {"id": str(r["id"]), "name": r["name"], "email": r["email"]},
    depends_on=[user_source],
)

fetch_order = HTTP(
    "fetch_order",
    # JSONPlaceholder doesn't have orders, so we simulate with todos
    url="https://jsonplaceholder.typicode.com/todos/${order_id}",
    extract=lambda r: {"id": str(r["id"]), "title": r["title"], "done": r["completed"]},
    depends_on=[order_source],
)

# Both fetch_user and fetch_order produce "id".
# Explicit mapping gives each a distinct local name before the merge.
summary = Transform(
    "summary",
    fn=lambda v: (
        f"Order '{v['order_title']}' "
        f"({'complete' if v['done'] else 'pending'}) "
        f"for {v['name']} ({v['email']})"
    ),
    depends_on=[
        (fetch_user,  {"user_id": "id", "name": "name", "email": "email"}),
        (fetch_order, {"order_id": "id", "order_title": "title", "done": "done"}),
    ],
)

results = asyncio.run(Graph(summary, workers=5).run())
print(results[0].value)
# Order 'delectus aut autem' (pending) for Leanne Graham (Sincere@april.biz)

# Provenance shows both independent upstream paths
for step in results[0].provenance:
    print(f"  [{step['node']}] {step['value']}")
```

**What's happening:** `fetch_user` and `fetch_order` run in parallel (different sources, same wave). `summary` has both as upstreams, so it runs once for the single cross-product combination (1 user × 1 order). The explicit `depends_on` mapping cleanly renames both `"id"` fields before they'd otherwise conflict.

---

## Custom async node

A fully custom node that calls an external service, applies business logic, and fans out.

```python
import asyncio
import aiohttp
from specialweek import Graph, Source, Node, Result


class GithubRepoNode(Node):
    """Fetches all repos for a GitHub user and fans them out."""

    async def run(self, value: dict, parents: list[Result]) -> list[Result]:
        username = value["username"]
        url = f"https://api.github.com/users/{username}/repos?per_page=10"

        async with aiohttp.ClientSession(headers={"User-Agent": "specialweek-example"}) as s:
            async with s.get(url) as response:
                if response.status != 200:
                    return []
                repos = await response.json()

        return [
            Result(
                {"name": r["name"], "stars": r["stargazers_count"], "username": username},
                self.node_id,
                parents,
            )
            for r in repos
            if not r["fork"]   # skip forks
        ]


class FormatNode(Node):
    async def run(self, value: dict, parents: list[Result]) -> list[Result]:
        line = f"{value['username']}/{value['name']}  ★{value['stars']}"
        return [Result(line, self.node_id, parents)]


source   = Source({"username": "torvalds"}, {"username": "gvanrossum"})
repos    = GithubRepoNode("repos",   depends_on=[source])
fmt      = FormatNode("format", depends_on=[repos])

results  = asyncio.run(Graph(fmt, workers=5).run())
results.sort(key=lambda r: -r.provenance[-2]["value"]["stars"])

for r in results:
    print(r.value)
```

**What's happening:** Two usernames fan out from `Source`. `GithubRepoNode` fetches repos for each user (running concurrently), filters forks, and fans out - one result per repo. `FormatNode` formats each repo as a single line. The provenance chain on each result contains the username that produced it, so results from different users are always attributable.
