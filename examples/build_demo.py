#!/usr/bin/env python3
"""Build a DAG plan from a config file and print it.

Runnable with nothing but the standard library:

    python3 examples/build_demo.py examples/orders_enrichment.json
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import DataformDagBuilder  # noqa: E402


def main(config_path: str) -> int:
    with open(config_path) as f:
        config = json.load(f)

    plan = DataformDagBuilder(config).build()

    scheduling = (
        f"assets={plan.input_assets}" if plan.input_assets else f"cron={plan.schedule!r}"
    )
    print(f"DAG: {plan.dag_id}  ({scheduling}, tz={plan.timezone}, tags={plan.tags})\n")

    print("Tasks:")
    for task in plan.tasks:
        detail = f"  — {task.params}" if task.params else ""
        print(f"  • {task.id}  [{task.kind}]{detail}")

    print("\nDependencies:")
    for upstream, downstream in plan.edges:
        print(f"  {upstream} → {downstream}")
    return 0


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "orders_enrichment.json")
    raise SystemExit(main(path))
