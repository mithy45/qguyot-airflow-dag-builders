# airflow-dag-builders

A small, example library that shows **how to industrialize Airflow DAG development**:
instead of hand-coding a DAG for every data flow, you write a short config and a
builder assembles the DAG for you — consistently, for everyone.

The idea in one line: **one config = one flow = one DAG**, generated.

## The design

- **A mother class, `BaseDagBuilder`** — owns everything that should be identical
  across patterns: config access & validation, the DAG envelope, data-aware
  scheduling on input Assets, and the "free" wrapper tasks (`start`, outcome
  recording). Add a pattern once, reuse it everywhere.
- **A pattern subclass, `DataformDagBuilder`** — only implements what is specific to
  a Dataform flow. A new pattern is a small, focused class, not a whole DAG.
- **A framework-agnostic `DagPlan`** — builders produce plain data (tasks + edges),
  so the logic is trivial to unit-test without an Airflow runtime. An
  `airflow_adapter` turns a plan into a real Airflow DAG.
- **Flows chain through Airflow Assets.** A flow can declare **input Assets**
  (optional) and **output Assets**. Input Assets drive data-aware scheduling — the
  flow runs when its inputs are refreshed, not on a clock. The run task emits the
  output Assets, which automatically triggers any downstream flow scheduled on them.
  No external message bus.
- **Dataform runs directly in a task.** The run uses the managed Dataform API
  operators (compile + invoke) — **no Cloud Run job in the middle**. The task *is*
  the Dataform run, and it is the task that produces the output Assets.

```
          start
            │
      run_dataform        ← managed Dataform API, directly in the task
       │        │           (emits the output Assets on success)
 record_success  record_failure

 scheduling: input Assets (data-aware) if declared, else the cron
```

## What a flow looks like

A team writes a single config (`examples/orders_enrichment.json`):

```json
{
  "name": "orders_daily_enrichment",
  "schedule": "0 6 * * *",
  "input_assets": ["bq://sales/raw/orders"],
  "output_assets": ["bq://sales/mart/orders_enriched"],
  "dataform": { "repository": "sales-transformations", "tag": "orders_enriched" }
}
```

See a consumer repository in action: **[qguyot-airflow-flow-example](https://github.com/mithy45/qguyot-airflow-flow-example)**.

## Run it

No dependencies for the builder and its tests — standard library only.

```bash
# Build a DAG plan from a config and print it
python3 examples/build_demo.py examples/orders_enrichment.json

# Run the tests
python3 -m unittest discover -s tests
```

The real Airflow wiring lives in `src/dagbuilders/airflow_adapter.py` (requires
`apache-airflow` 3.x + `apache-airflow-providers-google`); it is intentionally kept
out of the unit tests, which validate the builders through their plans.

## Layout

```
src/dagbuilders/
├── plan.py             # DagPlan / TaskSpec (framework-agnostic)
├── base.py             # BaseDagBuilder — the mother class
├── dataform.py         # DataformDagBuilder — the pattern
└── airflow_adapter.py  # DagPlan -> real Airflow DAG (Dataform API + Assets, no Cloud Run)
examples/               # a config + a runnable build demo
tests/                  # pure-python tests on the plan
```

> Example code, written from scratch to illustrate the approach — not production code.
