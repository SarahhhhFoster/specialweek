"""Custom node subclassing and fan-in (cross-product) example.

Demonstrates:
  - Subclassing Node directly for pure-Python compute nodes.
  - Fan-in: a multiply node whose two inputs come from independent source nodes.
    It runs once per cross-product combination: (5,2), (5,4), (3,2), (3,4).
  - Provenance showing both branches of the ancestry tree.
"""

import asyncio
from specialweek import Graph, Source, Node, Result


class MultiplyNode(Node):
    """Multiplies the 'x' and 'y' values from two upstream sources."""

    async def run(self, value: dict, parents: list[Result]) -> list[Result]:
        await asyncio.sleep(0.05)  # simulate work
        product = value["x"] * value["y"]
        return [Result({"product": product}, self.node_id, parents)]


async def main() -> None:
    # Two independent sources feed one fan-in node.
    # multiply runs for every (x, y) pair: (5,2), (5,4), (3,2), (3,4)
    source_x = Source({"x": 5}, {"x": 3}, node_id="source_x")
    source_y = Source({"y": 2}, {"y": 4}, node_id="source_y")

    multiply = MultiplyNode(
        "multiply",
        depends_on=[
            (source_x, {"x": "x"}),
            (source_y, {"y": "y"}),
        ],
    )

    graph = Graph(multiply, workers=4)
    results = await graph.run()

    results.sort(key=lambda r: r.value["product"])

    print("Products:")
    for r in results:
        print(f"  {r.value['product']}")

    print("\nProvenance for one result:")
    for step in results[0].provenance:
        print(f"  [{step['node']}] {step['value']}")


if __name__ == "__main__":
    asyncio.run(main())
