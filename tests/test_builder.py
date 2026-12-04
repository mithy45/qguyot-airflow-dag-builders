"""DAG-building tests — require apache-airflow (3.x) + providers-google/standard.
Skipped automatically when Airflow is not installed."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import IngestionConfig

try:
    from dagbuilders import IngestionBuilder
    import airflow  # noqa: F401
    HAS_AIRFLOW = True
except Exception:
    HAS_AIRFLOW = False

PARSING_TASK_ENV = "_AIRFLOW_PARSING_CONTEXT_TASK_ID"


def builder(**ingestion_overrides):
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
        "output_assets": ["bq://crm/raw/customers"],
        "ingestion": ingestion,
    }))


@unittest.skipUnless(HAS_AIRFLOW, "requires apache-airflow + providers")
class IngestionBuilderTest(unittest.TestCase):
    def test_whole_dag_without_check(self):
        dag = builder().build()
        self.assertEqual({t.task_id for t in dag.tasks},
                         {"start", "extract", "load", "end"})
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("extract", tasks["start"].downstream_task_ids)
        self.assertIn("load", tasks["extract"].downstream_task_ids)
        self.assertIn("end", tasks["load"].downstream_task_ids)

    def test_check_adds_a_task_and_reroutes_dependencies(self):
        dag = builder(enable_check=True).build()
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("check", tasks)
        self.assertIn("check", tasks["load"].downstream_task_ids)
        self.assertIn("end", tasks["check"].downstream_task_ids)
        # load no longer points straight at end
        self.assertNotIn("end", tasks["load"].downstream_task_ids)

    def test_task_ids_property_is_conditional(self):
        self.assertEqual(builder().task_ids, ["extract", "load"])
        self.assertEqual(builder(enable_check=True).task_ids,
                         ["extract", "load", "check"])

    def test_output_asset_is_emitted_by_the_terminal_task(self):
        # no check -> load is terminal and emits the output Asset
        load = {t.task_id: t for t in builder().build().tasks}["load"]
        self.assertTrue(any("crm/raw/customers" in a.uri for a in load.outlets))
        # with check -> check is terminal and emits instead
        tasks = {t.task_id: t for t in builder(enable_check=True).build().tasks}
        self.assertTrue(any("crm/raw/customers" in a.uri for a in tasks["check"].outlets))
        self.assertEqual(list(tasks["load"].outlets), [])

    def test_worker_parse_builds_only_the_current_task(self):
        os.environ[PARSING_TASK_ENV] = "load"
        try:
            dag = builder().build()
            self.assertEqual({t.task_id for t in dag.tasks}, {"load"})
        finally:
            del os.environ[PARSING_TASK_ENV]

    def test_worker_parse_for_a_bookend_task_builds_an_empty_operator(self):
        from airflow.operators.empty import EmptyOperator

        for bookend in ("start", "end"):
            os.environ[PARSING_TASK_ENV] = bookend
            try:
                dag = builder().build()
                self.assertEqual({t.task_id for t in dag.tasks}, {bookend})
                self.assertIsInstance(dag.get_task(bookend), EmptyOperator)
            finally:
                del os.environ[PARSING_TASK_ENV]

    def test_dag_is_instantiated_once(self):
        b = builder()
        self.assertIs(b.build(), b._dag)


if __name__ == "__main__":
    unittest.main()
