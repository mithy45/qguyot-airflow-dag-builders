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
CHECK_SQL = "SELECT COUNT(*) > 0 FROM `data-platform-prod.crm_raw.customers`"


@unittest.skipUnless(HAS_AIRFLOW, "requires apache-airflow + providers")
class IngestionBuilderTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        Path(self.base, "check.sql").write_text(CHECK_SQL)

    def tearDown(self):
        self._tmp.cleanup()

    def builder(self, input_assets=None, resources=None, **ingestion_overrides):
        ingestion = {
            "project": "data-platform-prod",
            "dataset": "crm_raw",
            "table": "customers",
            "source_bucket": "data-platform-landing",
            "source_objects": ["crm/customers/*.json"],
            "source_format": "NEWLINE_DELIMITED_JSON",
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
                         {"start", "extract", "load", "end"})
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("extract", tasks["start"].downstream_task_ids)
        self.assertIn("load", tasks["extract"].downstream_task_ids)
        self.assertIn("end", tasks["load"].downstream_task_ids)

    def test_check_adds_a_task_and_reroutes_dependencies(self):
        dag = self.builder(enable_check=True).build()
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("check", tasks)
        self.assertIn("check", tasks["load"].downstream_task_ids)
        self.assertIn("end", tasks["check"].downstream_task_ids)
        # load no longer points straight at end
        self.assertNotIn("end", tasks["load"].downstream_task_ids)

    def test_task_ids_property_is_conditional(self):
        self.assertEqual(self.builder().task_ids, ["extract", "load"])
        self.assertEqual(self.builder(enable_check=True).task_ids,
                         ["extract", "load", "check"])

    def test_output_asset_is_emitted_by_end_and_named_after_the_config(self):
        b = self.builder()
        self.assertEqual(b.output_asset.name, "customers_daily_ingest")
        dag = b.build()
        end = {t.task_id: t for t in dag.tasks}["end"]
        self.assertEqual([a.name for a in end.outlets], ["customers_daily_ingest"])
        # no other task emits an Asset — the output is produced exactly once, at the end
        others = [t for t in dag.tasks if t.task_id != "end"]
        self.assertTrue(all(not t.outlets for t in others))

    def test_start_has_no_inlets_when_no_input_assets(self):
        b = self.builder()
        self.assertEqual(b.input_assets, [])
        start = {t.task_id: t for t in b.build().tasks}["start"]
        self.assertEqual(list(start.inlets), [])

    def test_input_assets_land_on_start_as_inlets(self):
        b = self.builder(input_assets=["orders_daily_ingest", "events_daily_ingest"])
        self.assertEqual([a.name for a in b.input_assets],
                         ["orders_daily_ingest", "events_daily_ingest"])
        start = {t.task_id: t for t in b.build().tasks}["start"]
        self.assertEqual([a.name for a in start.inlets],
                         ["orders_daily_ingest", "events_daily_ingest"])

    def test_check_task_uses_the_sql_held_in_the_config(self):
        dag = self.builder(enable_check=True).build()
        check = {t.task_id: t for t in dag.tasks}["check"]
        self.assertEqual(check.sql, CHECK_SQL)

    def test_check_task_builds_from_memory_even_if_the_file_is_gone(self):
        # The SQL is read once at config construction; build() opens no file.
        b = self.builder(enable_check=True)
        Path(self.base, "check.sql").unlink()
        dag = b.build()
        check = {t.task_id: t for t in dag.tasks}["check"]
        self.assertEqual(check.sql, CHECK_SQL)

    def test_worker_parse_builds_only_the_current_task(self):
        os.environ[PARSING_TASK_ENV] = "load"
        try:
            dag = self.builder().build()
            self.assertEqual({t.task_id for t in dag.tasks}, {"load"})
        finally:
            del os.environ[PARSING_TASK_ENV]

    def test_worker_parse_for_end_builds_an_empty_operator_that_still_emits(self):
        from airflow.operators.empty import EmptyOperator

        os.environ[PARSING_TASK_ENV] = "end"
        try:
            dag = self.builder().build()
            self.assertEqual({t.task_id for t in dag.tasks}, {"end"})
            end = dag.get_task("end")
            self.assertIsInstance(end, EmptyOperator)
            self.assertEqual([a.name for a in end.outlets], ["customers_daily_ingest"])
        finally:
            del os.environ[PARSING_TASK_ENV]

    def test_resources_unset_keep_airflow_defaults(self):
        dag = self.builder().build()
        load = {t.task_id: t for t in dag.tasks}["load"]
        self.assertEqual(load.pool, "default_pool")   # no override
        self.assertEqual(dag.default_args, {})

    def test_declared_resources_apply_to_every_task_and_the_dag(self):
        dag = self.builder(enable_check=True, resources={
            "pool": "heavy_pool", "priority_weight": 10, "weight_rule": "absolute",
            "queue": "heavy", "max_active_tasks": 8, "max_active_runs": 1,
        }).build()
        self.assertEqual(dag.max_active_tasks, 8)
        self.assertEqual(dag.max_active_runs, 1)
        for tid in ("start", "extract", "load", "check", "end"):
            op = dag.get_task(tid)
            self.assertEqual(op.pool, "heavy_pool")
            self.assertEqual(op.priority_weight, 10)
            self.assertEqual(op.queue, "heavy")
            self.assertIn("Absolute", type(op.weight_rule).__name__)

    def test_dag_is_instantiated_once(self):
        b = self.builder()
        self.assertIs(b.build(), b._dag)


if __name__ == "__main__":
    unittest.main()
