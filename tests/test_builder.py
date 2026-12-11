"""DAG-building tests — require apache-airflow (3.x) + providers-google/standard.
Skipped automatically when Airflow is not installed."""
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import IngestionConfig

try:
    from dagbuilders import IngestionBuilder
    import airflow  # noqa: F401
    HAS_AIRFLOW = True
except Exception:
    HAS_AIRFLOW = False

PARSING_TASK_ENV = "_AIRFLOW_PARSING_CONTEXT_TASK_ID"
TRANSFORM_SQL = (
    "INSERT INTO `{{ params.target.project }}.{{ params.target.dataset }}.{{ params.target.table }}` "
    "SELECT * FROM `{{ params.source.project }}.{{ params.source.dataset }}.{{ params.source.table }}` "
    "WHERE _TABLE_SUFFIX = @run_date"
)
CHECK_SQL = (
    "SELECT COUNT(*) > 0 FROM "
    "`{{ params.target.project }}.{{ params.target.dataset }}.{{ params.target.table }}`"
)


@unittest.skipUnless(HAS_AIRFLOW, "requires apache-airflow + providers")
class IngestionBuilderTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        Path(self.base, "transform.sql").write_text(TRANSFORM_SQL)
        Path(self.base, "check.sql").write_text(CHECK_SQL)

    def tearDown(self):
        self._tmp.cleanup()

    def builder(self, input_assets=None, resources=None, **ingestion_overrides):
        ingestion = {
            "bucket": "landing-zone",
            "glob": "crm/customers/dt=*/*.jsonl",
            "file_format": "NEWLINE_DELIMITED_JSON",
            "target": {"project": "data-platform-prod", "dataset": "crm", "table": "customers_raw"},
            "sql_params": {
                "target": {"project": "data-platform-prod", "dataset": "crm", "table": "customers"},
                "source": {"project": "data-platform-prod", "dataset": "crm", "table": "customers_raw_*"},
            },
        }
        ingestion.update(ingestion_overrides)
        return IngestionBuilder(IngestionConfig.from_dict({
            "name": "customers_daily_ingest",
            "schedule": "0 5 * * *",
            "input_assets": input_assets or [],
            "resources": resources or {},
            "ingestion": ingestion,
        }, base_dir=self.base))

    def test_whole_dag_without_check(self):
        dag = self.builder().build()
        self.assertEqual({t.task_id for t in dag.tasks},
                         {"start", "load_raw", "transform", "end"})
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("load_raw", tasks["start"].downstream_task_ids)
        self.assertIn("transform", tasks["load_raw"].downstream_task_ids)
        self.assertIn("end", tasks["transform"].downstream_task_ids)

    def test_check_adds_a_task_and_reroutes(self):
        tasks = {t.task_id: t for t in self.builder(enable_check=True).build().tasks}
        self.assertIn("check", tasks)
        self.assertIn("check", tasks["transform"].downstream_task_ids)
        self.assertIn("end", tasks["check"].downstream_task_ids)
        self.assertNotIn("end", tasks["transform"].downstream_task_ids)

    def test_load_raw_targets_the_date_sharded_raw_staging(self):
        from dagbuilders.ingestion.builder import _RUN_DATE
        load = {t.task_id: t for t in self.builder().build().tasks}["load_raw"]
        self.assertEqual(load.destination_project_dataset_table,
                         f"data-platform-prod.crm.customers_raw_{_RUN_DATE}")
        self.assertEqual(load.source_objects, ["crm/customers/dt=*/*.jsonl"])

    def test_transform_binds_the_run_date_query_parameter(self):
        from dagbuilders.ingestion.builder import _RUN_DATE
        transform = {t.task_id: t for t in self.builder().build().tasks}["transform"]
        qp = transform.configuration["query"]["queryParameters"][0]
        self.assertEqual(qp["name"], "run_date")
        self.assertEqual(qp["parameterValue"]["value"], _RUN_DATE)

    def test_run_date_renders_without_a_logical_date(self):
        """Asset-triggered runs have no logical_date (so no ds_nodash): _RUN_DATE must still
        render a YYYYMMDD date from the DagRun — data_interval_end, else run_after."""
        import pendulum
        from dagbuilders.ingestion.builder import _RUN_DATE
        template = self.builder()._dag.get_template_env().from_string(_RUN_DATE)

        class _AssetRun:            # no data interval, as for an asset-triggered run
            data_interval_end = None
            run_after = pendulum.datetime(2026, 12, 11, tz="UTC")
        self.assertEqual(template.render(dag_run=_AssetRun()), "20261211")

        class _CronRun:             # data interval present -> it wins
            data_interval_end = pendulum.datetime(2026, 1, 2, tz="UTC")
            run_after = pendulum.datetime(2026, 12, 11, tz="UTC")
        self.assertEqual(template.render(dag_run=_CronRun()), "20260102")

    def test_transform_injects_target_and_source_params(self):
        transform = {t.task_id: t for t in self.builder().build().tasks}["transform"]
        self.assertEqual(transform.params["target"],
                          {"project": "data-platform-prod", "dataset": "crm", "table": "customers"})
        self.assertEqual(transform.params["source"],
                          {"project": "data-platform-prod", "dataset": "crm", "table": "customers_raw_*"})
        self.assertEqual(transform.configuration["query"]["query"], TRANSFORM_SQL)

    def test_from_json_renders_env_before_parsing(self):
        text = """{
            "name": "customers_daily_ingest",
            "ingestion": {
                "bucket": "landing-zone",
                "glob": "crm/customers/dt=*/*.jsonl",
                "target": {"project": "data-platform-{{ env }}", "dataset": "crm", "table": "customers_raw"},
                "sql_params": {
                    "target": {"project": "data-platform-{{ env }}", "dataset": "crm", "table": "customers"},
                    "source": {"project": "data-platform-{{ env }}", "dataset": "crm", "table": "customers_raw_*"}
                }
            }
        }"""
        cfg = IngestionConfig.from_json(text, base_dir=self.base)
        self.assertEqual(cfg.target["project"], "data-platform-dev")
        self.assertEqual(cfg.sql_params["target"]["project"], "data-platform-dev")
        self.assertEqual(cfg.sql_params["source"]["project"], "data-platform-dev")

    def test_output_asset_on_end_named_after_the_config(self):
        b = self.builder()
        self.assertEqual(b.output_asset.name, "customers_daily_ingest")
        end = {t.task_id: t for t in b.build().tasks}["end"]
        self.assertEqual([a.name for a in end.outlets], ["customers_daily_ingest"])

    def test_input_assets_land_on_start(self):
        b = self.builder(input_assets=["orders_daily_ingest"])
        start = {t.task_id: t for t in b.build().tasks}["start"]
        self.assertEqual([a.name for a in start.inlets], ["orders_daily_ingest"])

    def test_declared_resources_apply_to_every_task_and_the_dag(self):
        dag = self.builder(resources={
            "pool": "heavy_pool", "priority_weight": 10, "queue": "heavy", "max_active_runs": 1,
        }).build()
        self.assertEqual(dag.max_active_runs, 1)
        for tid in ("start", "load_raw", "transform", "end"):
            op = dag.get_task(tid)
            self.assertEqual(op.pool, "heavy_pool")
            self.assertEqual(op.priority_weight, 10)
            self.assertEqual(op.queue, "heavy")

    def test_worker_parse_builds_only_the_current_task(self):
        os.environ[PARSING_TASK_ENV] = "transform"
        try:
            dag = self.builder().build()
            self.assertEqual({t.task_id for t in dag.tasks}, {"transform"})
        finally:
            del os.environ[PARSING_TASK_ENV]

    def test_dag_is_instantiated_once(self):
        b = self.builder()
        self.assertIs(b.build(), b._dag)

    def test_schedule_uses_cron_without_input_assets(self):
        self.assertEqual(self.builder()._schedule(), "0 5 * * *")

    def test_schedule_uses_assets_when_declared(self):
        schedule = self.builder(input_assets=["orders_daily_ingest"])._schedule()
        self.assertEqual([a.name for a in schedule], ["orders_daily_ingest"])

    def test_start_has_no_inlets_without_input_assets(self):
        start = {t.task_id: t for t in self.builder().build().tasks}["start"]
        self.assertEqual(list(start.inlets), [])

    def test_load_raw_autodetects_schema(self):
        load = {t.task_id: t for t in self.builder().build().tasks}["load_raw"]
        self.assertTrue(load.autodetect)


if __name__ == "__main__":
    unittest.main()
