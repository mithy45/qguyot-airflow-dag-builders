# airflow-dag-builders

A small, example library that shows **how to industrialize Airflow DAG development**:
instead of hand-coding a DAG for every data flow, a team writes a short config and a
builder assembles the DAG — consistently, for everyone.

The idea in one line: **one config = one flow = one DAG**, generated.

## The design

- **A mother class, `DagBuilder`** — owns the DAG envelope and the two mandatory
  bookend tasks (`start` and `end`, plain `EmptyOperator`s) that every flow gets for
  free, plus data-aware scheduling on input Assets. A new flow kind only adds its own
  tasks between `start` and `end`.
- **A kind subclass, `DataformBuilder`** — declares its task ids and implements
  `make_task(task_id)`, returning **one operator per task**. A new kind is a small,
  focused class, not a whole DAG. Each kind lives in its own folder.
- **A self-validating config dataclass per kind, `DataformConfig`** — validates
  *its own* requirements on construction, so a bad flow fails loudly at build time.
- **`build()` vs `build(task_id=...)`** — `build()` builds the whole DAG;
  `build(task_id=...)` builds only that one task. Useful on Cloud Composer, where the
  DAG file is parsed repeatedly and building a single task keeps parsing cheap.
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
    def build(self, task_id=None):
        with self._dag() as dag:
            if task_id is not None:
                self._make(task_id)                 # one task
            else:
                ids = ["start", *self.task_ids, "end"]
                tasks = [self._make(i) for i in ids]
                for up, down in zip(tasks, tasks[1:]):
                    up >> down                       # start >> ... >> end
        return dag

class DataformBuilder(DagBuilder):
    task_ids = ["compile", "run_dataform"]
    def make_task(self, task_id):
        ...  # returns exactly one operator for each id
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
├── builder.py           # DagBuilder — the mother class (start/end, build / build(task_id))
└── dataform/            # the Dataform kind
    ├── builder.py       # DataformBuilder — one operator per task, Dataform API, no Cloud Run
    └── config.py        # DataformConfig — self-validating dataclass
examples/                # a config + a runnable build demo
tests/                   # pure-python config tests + Airflow builder tests (auto-skipped)
```

Adding a new kind = a new folder with its `builder.py` + `config.py`.

> Example code, written from scratch to illustrate the approach — not production code.
