#!/usr/bin/env python3
"""Counts how often a session changes its instance, from the log of llm-d-router.

    python3 session_moves.py router.log

The client sends x-request-id: <session>-<turn>, and the router runs with log_level 3 or more.
"""
import collections
import json
import sys


def picks(lines):
    """Yields (session, instance) of each routed request, in the order of the log."""
    for line in lines:
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if isinstance(entry, dict) and entry.get("body") == "Request handled":
            session, _, turn = entry.get("x-request-id", "").rpartition("-")
            if session and turn:
                yield session, entry["endpoint"]


def main():
    with open(sys.argv[1], encoding="utf-8") as log:
        turns = collections.defaultdict(list)
        for session, instance in picks(log):
            turns[session].append(instance)
    if not turns:
        sys.exit("no routed request with an x-request-id of the form <session>-<turn>")
    later = new = back = 0
    for instances in turns.values():
        for i in range(1, len(instances)):
            later += 1
            if instances[i] != instances[i - 1]:
                if instances[i] in instances[:i]:
                    back += 1
                else:
                    new += 1
    moved = sum(len(set(instances)) > 1 for instances in turns.values())
    share = lambda n, total: f"{n:>7} ({100 * n / max(total, 1):.1f}%)"
    print(f"sessions                             {len(turns):>7}")
    print(f"  on more than one instance          {share(moved, len(turns))}")
    print(f"turns after the first                {later:>7}")
    print(f"  on another instance than before    {share(new + back, later)}")
    print(f"    that never served the session    {share(new, later)}")
    print(f"    that served an earlier turn      {share(back, later)}")


if __name__ == "__main__":
    main()
