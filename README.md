# airflow-dag-builders

A small, example library that shows **how to industrialize Airflow DAG development**:
instead of hand-coding a DAG for every data flow, a team writes a short config and a
builder assembles the DAG — consistently, for everyone.

The idea in one line: **one config = one flow = one DAG**, generated.

## The design

- **A mother class, `DagBuilder`** — instantiates the DAG **once** (`self._dag`),
  owns the two mandatory bookend tasks (`start` and `end`, plain `EmptyOperator`s),
  and handles data-aware scheduling on input Assets.
- **A kind subclass, `DataformBuilder`** — implements two things: `make_task(task_id)`
  (returns **one operator per task**) and `wire(start, end)` (creates its tasks and
  **sets their dependencies**). Each kind lives in its own folder.
- **Polymorphism** — `self.make_task(...)` resolves to the subclass's method; the
  mother only declares the contract. `start`/`end` are created by the mother, never
  through `make_task`.
- **A self-validating config dataclass per kind, `DataformConfig`** — validates
  *its own* requirements on construction, so a bad flow fails loudly at build time.
- **Single-task parsing on the worker** — `build()` takes no argument and always reads
  `get_parsing_context().task_id`. On the scheduler it is `None` → the whole DAG is
  built. On the worker, the file is parsed once per task and `task_id` is set → a
  **minimalist DAG with only that task** is generated, which keeps parsing cheap.
- **Flows chain through Airflow Assets.** Input Assets (optional) drive data-aware
  scheduling; the run task emits the output Assets, which automatically triggers any
  downstream flow scheduled on them. No external message bus.
- **Dataform runs directly in a task.** The run uses the managed Dataform API
  operators (compile + invoke) — **no Cloud Run job**. The task *is* the Dataform run,
  and it is the task that emits the output Assets.

```
start → compile → run_dataform → end
                     └ emits the output Assets on success

scheduling: input Assets (data-aware) if declared, else the cron
```

## The builders

```python
class DagBuilder:
    def __init__(self, config):
        self.config = config
        self._dag = self._init_dag()                 # instantiated once

    def build(self):
        task_id = get_parsing_context().task_id      # set on the worker
        with self._dag:
            if task_id is not None:
                self._make(task_id)                  # minimalist: one task
            else:
                start = EmptyOperator(task_id="start")
                end = EmptyOperator(task_id="end")
                self.wire(start, end)                # subclass owns dependencies
        return self._dag

class DataformBuilder(DagBuilder):
    def make_task(self, task_id):
        ...  # returns exactly one operator for each id

    def wire(self, start, end):
        start >> self.make_task("compile") >> self.make_task("run_dataform") >> end
```

## Where the DAG is generated

Each **flow repo** owns its config and a tiny DAG file. The CI/CD ships it to the
**Cloud Composer** bucket on GCS; Composer discovers the DAG and the shared
`dagbuilders` library (synced to the same environment) turns the config into the DAG.
See it in action: **[qguyot-airflow-flow-example](https://github.com/mithy45/qguyot-airflow-flow-example)**.

## Run it

The config layer is pure Python (standard library only):

```bash
# Config validation tests — no Airflow needed
python3 -m unittest discover -s tests
```

Building the DAG needs Airflow:

```bash
pip install "apache-airflow==3.*" apache-airflow-providers-google
python3 examples/build_demo.py examples/orders_enrichment.json
```

## Layout

One folder per flow kind keeps them cleanly separated:

```
src/dagbuilders/
├── config.py            # DagConfig — the shared base config
├── builder.py           # DagBuilder — the mother class (DAG once, start/end, get_parsing_context)
└── dataform/            # the Dataform kind
    ├── builder.py       # DataformBuilder — one operator per task, Dataform API, no Cloud Run
    └── config.py        # DataformConfig — self-validating dataclass
examples/                # a config + a runnable build demo
tests/                   # pure-python config tests + Airflow builder tests (auto-skipped)
```

Adding a new kind = a new folder with its `builder.py` + `config.py`.

> Example code, written from scratch to illustrate the approach — not production code.
