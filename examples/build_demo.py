#!/usr/bin/env python3
"""Build a real Airflow DAG from a config file and print its structure.

Requires apache-airflow (3.x) + apache-airflow-providers-google.

    python3 examples/build_demo.py examples/orders_enrichment.json
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import DataformConfig  # noqa: E402


def main(config_path: str) -> int:
    with open(config_path) as f:
        raw = json.load(f)

    config = DataformConfig.from_dict(raw)  # validates on construction

    try:
        from dagbuilders import DataformBuilder
    except ModuleNotFoundError:
        print("Config is valid:", config)
        print("\nInstall apache-airflow + apache-airflow-providers-google to build the DAG.")
        return 0

    dag = DataformBuilder(config).build()
    print(f"Whole DAG: {dag.dag_id}  tasks={[t.task_id for t in dag.tasks]}")
    for task in dag.tasks:
        for down in task.downstream_task_ids:
            print(f"  {task.task_id} -> {down}")

    # Simulate what a Composer worker does: parse for a single task.
    os.environ["_AIRFLOW_PARSING_CONTEXT_TASK_ID"] = "run_dataform"
    try:
        single = DataformBuilder(config).build()
        print(f"\nWorker parse (one task): tasks={[t.task_id for t in single.tasks]}")
    finally:
        del os.environ["_AIRFLOW_PARSING_CONTEXT_TASK_ID"]
    return 0


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "orders_enrichment.json")
    raise SystemExit(main(path))
