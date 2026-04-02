"""Fetch XKCD comic titles and look up the first word of each in a dictionary.

Twenty comics run through the full pipeline concurrently; the worker limit
keeps things polite while still showing real parallelism. Timing is printed so
you can see that all twenty finish in roughly the time it takes to do one or two
sequential requests, not twenty.
"""

import asyncio
import time
from specialweek import Graph, Source, HTTP, Transform


def build_graph(comic_ids: list[str]) -> Graph:
    source = Source(*[{"id": cid} for cid in comic_ids])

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
        "first_word",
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
        extract=lambda r: {
            "word": r[0]["word"],
            "definition": r[0]["meanings"][0]["definitions"][0]["definition"],
        },
        on_error={404: lambda v: {"word": v["word"], "definition": "(no definition found)"}},
        fallback={"word": "?", "definition": "(error fetching definition)"},
        retries=2,
        retry_delay=1.0,
        concurrency=5,
        depends_on=[first_word],
    )

    # 20 comics run concurrently; concurrency=5 on the dictionary node keeps
    # us from hammering that API while still showing real parallelism.
    return Graph(define, workers=20)


async def main() -> None:
    comic_ids = [str(i) for i in range(2630, 2650)]  # 20 comics

    print(f"Fetching {len(comic_ids)} comics in parallel...\n")
    t0 = time.perf_counter()

    graph = build_graph(comic_ids)
    results = await graph.run()

    elapsed = time.perf_counter() - t0

    # Sort by comic number for readable output.
    results.sort(key=lambda r: r.provenance[1]["value"].get("id") or 0)

    for r in results:
        source_val = r.provenance[0]["value"]   # {"id": "2630"}
        comic_val  = r.provenance[1]["value"]   # {"id": 2630, "title": "..."}
        print(
            f"#{source_val['id']:>4}  \"{comic_val['title']}\"\n"
            f"        first word: {r.value['word']!r}\n"
            f"        definition: {r.value['definition']}\n"
        )

    print(f"Done. {len(results)} comics in {elapsed:.2f}s")


if __name__ == "__main__":
    asyncio.run(main())
