"""Cycle detection for workflows: iterative DFS with three colours, O(V + E).

Iterative so a 500-deep chain cannot hit Python's recursion limit. A back-edge to a GREY node is a
loop, and the loop path is read straight off the grey stack: "a -> b -> c -> a" ("->" = depends on).
"""

WHITE, GREY, BLACK = 0, 1, 2


def find_cycle(graph: dict[str, list[str]]) -> list[str] | None:
    """graph[node] = nodes it depends on (local keys only). Returns a loop path, or None."""
    colour = {n: WHITE for n in graph}
    for root in graph:
        if colour[root] != WHITE:
            continue
        stack: list[tuple[str, int]] = [(root, 0)]  # (node, index of the next dependency to visit)
        path: list[str] = [root]
        colour[root] = GREY
        while stack:
            node, i = stack[-1]
            deps = graph[node]
            if i == len(deps):
                stack.pop()
                path.pop()
                colour[node] = BLACK
                continue
            stack[-1] = (node, i + 1)
            nxt = deps[i]
            if colour[nxt] == GREY:
                return path[path.index(nxt):] + [nxt]
            if colour[nxt] == WHITE:
                colour[nxt] = GREY
                stack.append((nxt, 0))
                path.append(nxt)
    return None
