# airflow-dag-builders

A small, example library that shows **how to industrialize Airflow DAG development**:
instead of hand-coding a DAG for every data flow, a team writes a short config and a
builder assembles the DAG — consistently, for everyone.

The idea in one line: **one config = one flow = one DAG**, generated.

## The design

- **A mother class, `DagBuilder`** — instantiates the DAG **once** (`self._dag`),
  owns the two mandatory bookend tasks (`start` and `end`), and handles data-aware
  scheduling on input Assets.
- **Exactly one output Asset per DAG, never configured.** Every flow produces a single
  output Asset, **named after the config's `name`**, emitted by the mother's `end` task.
  It is never in the config and never left to a kind — the mother guarantees it. (An
  `EmptyOperator` carrying `outlets` is *not* fast-tracked by the scheduler, so `end`
  really runs and emits the Asset once everything upstream has succeeded.)
- **Optional input Assets on `start`.** A flow's only configurable Assets are its
  `input_assets` — the upstream outputs it consumes. The mother puts them as `inlets` on
  the `start` task and uses them for data-aware scheduling (the flow runs when they
  refresh). Declare none and `start` simply has no inlets (it schedules on the cron).
- **Resource management, declared once per flow.** A flow may set `pool`,
  `priority_weight`, `weight_rule` and `queue` (applied to **every** task through the
  DAG's `default_args`) plus DAG-level `max_active_tasks` / `max_active_runs`. Whatever
  is left unset keeps Airflow's default — so a greedy flow can be boxed into a small pool
  with no per-task boilerplate:

  ```json
  "resources": {
    "pool": "heavy_pool",
    "priority_weight": 10,
    "weight_rule": "absolute",
    "max_active_runs": 1
  }
  ```
- **A kind subclass, `IngestionBuilder`** — provides three things: a `task_ids` property
  (its tasks, **possibly conditional on the config**), `make_task(task_id)` (returns
  **one operator per task**), and `get_dependencies()` (the edges **between its own
  tasks** — never `start`/`end`). Each kind lives in its own folder.
- **The subclass never mentions `start`/`end`.** The mother creates them, wires the
  kind's internal edges, then **auto-connects** `start` to the entry task(s) and the exit
  task(s) to `end` — so no implementation repeats that boilerplate.
- **Polymorphism** — `self.make_task(...)` resolves to the subclass's method; the
  mother only declares the contract.
- **A self-validating config dataclass per kind, `IngestionConfig`** — validates
  *its own* requirements on construction, so a bad flow fails loudly. It **reads the
  flow's `transform.sql` (and `check.sql` when the check is enabled) once, here, and keeps
  the content in memory** — so the builder itself opens no file, and task construction
  (including the single-task parse on a worker) does no repeated I/O.
- **Single-task parsing on the worker** — `build()` takes no argument and always reads
  `get_parsing_context().task_id`. On the scheduler it is `None` → the whole DAG is
  built. On the worker, the file is parsed once per task and `task_id` is set → a
  **minimalist DAG with only that task** is generated, which keeps parsing cheap.
- **The ingestion kind does *load_raw → transform → [check]*** — one operator each:
  load the globbed source files into a **date-sharded** raw table (`GCSToBigQueryOperator`),
  run the flow's `transform.sql` as an INSERT INTO the target (`BigQueryInsertJobOperator`),
  then optionally assert the result with `check.sql` (`BigQueryCheckOperator`). The SQL is
  **not** hard-coded: it comes from the flow's own `transform.sql` / `check.sql`.

```
[input Assets] ⇢ start → load_raw → transform → [check] → end ⇢ one output Asset (= config name)
                 └ inlets (optional)                             └ outlet on end

load_raw lands in a date-sharded raw table; transform runs transform.sql (INSERT INTO target)
[check] appears only when enable_check is set (and reads the flow's check.sql)
scheduling: input Assets (data-aware) if declared, else the cron
```

## The builders

```python
class DagBuilder:                                    # the mother
    @property
    def output_asset(self):
        return Asset(name=self.config.name)          # one per DAG, from the config name

    @property
    def input_assets(self):
        return [Asset(name=a) for a in self.config.input_assets]  # optional, for start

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
        if task_id == "start":
            return EmptyOperator(task_id="start", inlets=self.input_assets)  # optional
        if task_id == "end":
            # outlets keep the scheduler from fast-tracking it, so end runs and emits.
            return EmptyOperator(task_id="end", outlets=[self.output_asset])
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

class IngestionBuilder(DagBuilder):                  # the kind
    @property
    def task_ids(self):
        ids = ["load_raw", "transform"]
        if self.config.enable_check:
            ids.append("check")
        return ids

    def make_task(self, task_id):
        ...  # dispatch to make_load_raw_task / make_transform_task / make_check_task

    def get_dependencies(self):              # only edges between its own tasks
        deps = [("load_raw", "transform")]
        if self.config.enable_check:
            deps.append(("transform", "check"))
        return deps
```

## Deploying on Cloud Composer

Two folders, one rule each:

- the **library** (`dagbuilders/`) goes to the environment's **`plugins/`** folder —
  Composer puts `plugins/` on the Python path, so `from dagbuilders import ...` works;
- each **flow is a folder** (its DAG file + `flow.json` + `transform.sql`, plus `check.sql`
  when the check is on) that goes to **`dags/`** as `dags/<flow>/` — the files travel
  together, so paths resolve.

| | Library | Flow folders |
|---|---|---|
| **Local (`composer-dev`)** | `<env>/plugins/dagbuilders/` | `<env>/dags/<flow>/` |
| **GCP Composer** | `gs://<composer-bucket>/plugins/dagbuilders/` | `gs://<composer-bucket>/dags/<flow>/` |

On GCP the sync is usually done by CI/CD. Same layout, same code. See a consumer repo:
**[qguyot-orders-ingestion](https://github.com/mithy45/qguyot-orders-ingestion)**.

### Two Composer gotchas (learned the hard way)

- **Use absolute imports inside the library** (`from dagbuilders.builder import ...`, not
  `from ..builder import ...`). Composer imports each file in `plugins/` on its own, not as
  a package, so relative imports raise *attempted relative import with no known parent package*.
- **Every DAG file must contain the word "airflow"** (and "dag"). Airflow's `safe_mode`
  only parses a file in `dags/` if it contains both strings; a file that merely imports this
  library and calls `.build()` can contain neither, and Airflow skips it with **no error and
  no DAG**. A one-line comment (`# Airflow DAG`) is enough.

> Verified on a real Airflow 3 (Composer 3) environment — the whole-DAG build
> (`load_raw → transform → [check]`), the single output Asset on `end`, optional input
> Assets as inlets on `start`, the SQL read once into memory (`transform.sql` / `check.sql`),
> and the single-task worker parse.

## Run it

The config layer needs no Airflow — `from_dict`/`validate` are standard library only, and
`from_json`/`validate_json` add just Jinja2 (for the `{{ env }}` templating):

```bash
# Config validation tests — no Airflow needed
python3 -m unittest discover -s tests
```

Building a DAG needs Airflow. The four-line DAG that calls this library is generated by
the platform's CI/CD, not written by hand — see how in
**[qguyot-data-cicd](https://github.com/mithy45/qguyot-data-cicd)** (the generic template
it drops into each flow folder), and the example flow folders it consumes in
**[qguyot-orders-ingestion](https://github.com/mithy45/qguyot-orders-ingestion)**.
Put this library on the `PYTHONPATH` (or in Composer's `plugins/`) and the generated DAG resolves.

```bash
pip install "apache-airflow==3.*" apache-airflow-providers-google
```

## Layout

One folder per flow kind keeps them cleanly separated:

```
src/dagbuilders/
├── config.py            # DagConfig — the shared base config (no output Asset here)
├── builder.py           # DagBuilder — the mother (DAG once, start/end, the output Asset on end)
└── ingestion/           # the ingestion kind
    ├── builder.py       # IngestionBuilder — one operator per task (load_raw → transform → [check])
    └── config.py        # IngestionConfig — self-validating dataclass, requires transform.sql
tests/                   # pure-python config tests + Airflow builder tests (auto-skipped)
```

Adding a new kind = a new folder with its `builder.py` + `config.py`.

## Validating a flow from another repo

This repo is the source of truth for whether a flow's config is valid. It exposes a
**per-type validation endpoint** as a reusable workflow, so another repo (e.g. a central
CI/CD) can send a flow's config and get the errors back — without importing or
re-implementing anything:

```
.github/workflows/validate-ingestion.yml   # calls DagConfig.validate via ci/validate_ingestion.py
```

Each repo type gets its own `validate-<type>.yml` as more types are added. Callers invoke
it with `uses: mithy45/qguyot-airflow-dag-builders/.github/workflows/validate-ingestion.yml@main`.

> Example code, written from scratch to illustrate the approach — not production code.
