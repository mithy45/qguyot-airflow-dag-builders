#!/usr/bin/env python3
"""Build a real Airflow DAG from a config file and print its structure.

Requires apache-airflow (3.x) + apache-airflow-providers-google.

    python3 examples/build_demo.py examples/customers_daily_ingest/flow.json
"""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import IngestionConfig  # noqa: E402


def main(config_path: str) -> int:
    with open(config_path) as f:
        raw = json.load(f)

    # Each flow is a folder holding flow.json *and* check.sql; pass it so the config can
    # read (once) and validate the check query from that folder.
    base_dir = os.path.dirname(os.path.abspath(config_path))
    config = IngestionConfig.from_dict(raw, base_dir=base_dir)  # validates on construction

    try:
        from dagbuilders import IngestionBuilder
    except ModuleNotFoundError:
        print("Config is valid:", config)
        print("\nInstall apache-airflow + apache-airflow-providers-google to build the DAG.")
        return 0

    builder = IngestionBuilder(config)
    dag = builder.build()
    print(f"Whole DAG: {dag.dag_id}  tasks={[t.task_id for t in dag.tasks]}")
    for task in dag.tasks:
        for down in task.downstream_task_ids:
            print(f"  {task.task_id} -> {down}")
    print(f"Output Asset (emitted by 'end'): {builder.output_asset.name}")

    # Simulate what a Composer worker does: parse for a single task.
    os.environ["_AIRFLOW_PARSING_CONTEXT_TASK_ID"] = "load"
    try:
        single = IngestionBuilder(config).build()
        print(f"\nWorker parse (one task): tasks={[t.task_id for t in single.tasks]}")
    finally:
        del os.environ["_AIRFLOW_PARSING_CONTEXT_TASK_ID"]
    return 0


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "customers_daily_ingest", "flow.json")
    raise SystemExit(main(path))
