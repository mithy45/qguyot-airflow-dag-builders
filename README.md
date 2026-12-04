# airflow-dag-builders

A small, example library that shows **how to industrialize Airflow DAG development**:
instead of hand-coding a DAG for every data flow, a team writes a short config and a
builder assembles the DAG — consistently, for everyone.

The idea in one line: **one config = one flow = one DAG**, generated.

## The design

- **A mother class, `DagBuilder`** — instantiates the DAG **once** (`self._dag`),
  owns the two mandatory bookend tasks (`start` and `end`, plain `EmptyOperator`s),
  and handles data-aware scheduling on input Assets.
- **A kind subclass, `DataformBuilder`** — provides three things: a `task_ids` property
  (its tasks, **possibly conditional on the config**), `make_task(task_id)` (returns
  **one operator per task**), and `get_dependencies()` (the edges **between its own
  tasks** — never `start`/`end`). Each kind lives in its own folder.
- **The subclass never mentions `start`/`end`.** The mother creates them, wires the
  kind's internal edges, then **auto-connects** `start` to the entry task(s) and the exit
  task(s) to `end` — so no implementation repeats that boilerplate.
- **Polymorphism** — `self.make_task(...)` resolves to the subclass's method; the
  mother only declares the contract.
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
start → compile → [validate] → run_dataform → end
                                  └ emits the output Assets on success

[validate] appears only when enable_validation is set
scheduling: input Assets (data-aware) if declared, else the cron
```

## The builders

```python
class DagBuilder:                                    # the mother
    def build(self):
        task_id = get_parsing_context().task_id      # set on the worker
        with self._dag:
            tasks = {}
            if task_id is not None:
                tasks[task_id] = self._build_task(task_id)  # one task only
            else:
                tasks["start"] = self._build_task("start")
                tasks["end"] = self._build_task("end")
                for tid in self.task_ids:
                    tasks[tid] = self._build_task(tid)
                self.set_dependencies(tasks)                # applies the edges
        return self._dag

    def _build_task(self, task_id):
        # start/end are the mother's — EmptyOperator here, but nothing forces that.
        if task_id == "start":
            return EmptyOperator(task_id="start")
        if task_id == "end":
            return EmptyOperator(task_id="end")
        return self.make_task(task_id)

    def set_dependencies(self, tasks):
        deps = self.get_dependencies()
        for up, down in deps:
            tasks[up] >> tasks[down]
        # auto-connect start/end: entry = no internal upstream, exit = no internal downstream
        has_up = {d for _, d in deps}
        has_down = {u for u, _ in deps}
        for tid in self.task_ids:
            if tid not in has_up:   tasks["start"] >> tasks[tid]
            if tid not in has_down: tasks[tid] >> tasks["end"]

class DataformBuilder(DagBuilder):                   # the kind
    @property
    def task_ids(self):
        ids = ["compile"]
        if self.config.enable_validation:
            ids.append("validate")
        ids.append("run_dataform")
        return ids

    def make_task(self, task_id):
        ...  # dispatch to make_compile_task / make_validation_task / make_run_task

    def get_dependencies(self):              # only edges between its own tasks
        if self.config.enable_validation:
            return [("compile", "validate"), ("validate", "run_dataform")]
        return [("compile", "run_dataform")]
```

## Deploying on Cloud Composer

Two folders, one rule each:

- the **library** (`dagbuilders/`) goes to the environment's **`plugins/`** folder —
  Composer puts `plugins/` on the Python path, so `from dagbuilders import ...` works;
- each **flow's DAG file** (plus its config) goes to **`dags/`**.

| | Library | DAG files |
|---|---|---|
| **Local (`composer-dev`)** | `<env>/plugins/dagbuilders/` | `<env>/dags/` |
| **GCP Composer** | `gs://<composer-bucket>/plugins/dagbuilders/` | `gs://<composer-bucket>/dags/` |

On GCP the sync is usually done by CI/CD. Same layout, same code. See a consumer repo:
**[qguyot-airflow-flow-example](https://github.com/mithy45/qguyot-airflow-flow-example)**.

### Two Composer gotchas (learned the hard way)

- **Use absolute imports inside the library** (`from dagbuilders.builder import ...`, not
  `from ..builder import ...`). Composer imports each file in `plugins/` on its own, not as
  a package, so relative imports raise *attempted relative import with no known parent package*.
- **Every DAG file must contain the word "airflow"** (and "dag"). Airflow's `safe_mode`
  only parses a file in `dags/` if it contains both strings; a file that merely imports this
  library and calls `.build()` can contain neither, and Airflow skips it with **no error and
  no DAG**. A one-line comment (`# Airflow DAG`) is enough.

> Verified on a real Airflow 3 (Composer 3) environment — the whole-DAG build, the
> conditional `validate` task, and the single-task worker parse.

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
