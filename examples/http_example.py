"""Fetch a user, then fan out to fetch all their posts.

Demonstrates:
  - Sequential HTTP nodes declared with depends_on=[...].
  - Fan-out: the posts endpoint returns a list, so each post becomes its own
    result flowing independently through any further downstream nodes.
  - Provenance linking each post back through the user fetch to the source.
"""

import asyncio
from specialweek import Graph, Source, HTTP


async def main() -> None:
    source = Source({"user_id": "1"})

    fetch_user = HTTP(
        "fetch_user",
        url="https://jsonplaceholder.typicode.com/users/${user_id}",
        extract=lambda r: {
            "user_id": str(r["id"]),
            "name": r["name"],
            "username": r["username"],
            "email": r["email"],
        },
        depends_on=[source],
    )

    # Response is a list of posts → fans out, one result per post.
    fetch_posts = HTTP(
        "fetch_posts",
        url="https://jsonplaceholder.typicode.com/users/${user_id}/posts",
        extract=lambda r: r,
        depends_on=[fetch_user],
    )

    graph = Graph(fetch_posts, workers=5)
    results = await graph.run()

    print(f"Found {len(results)} posts\n")

    for r in results:
        post = r.value
        user = r.provenance[1]["value"]   # {"user_id": ..., "name": ..., ...}
        print(f"[{user['name']}] {post['title']}")

    print("\n--- Provenance for first result ---")
    for step in results[0].provenance:
        print(f"  [{step['node']}] {step['value']}")


if __name__ == "__main__":
    asyncio.run(main())
