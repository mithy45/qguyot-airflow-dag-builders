"""DAG-building tests — require apache-airflow (3.x) + providers-google.
Skipped automatically when Airflow is not installed."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import DataformConfig

try:
    from dagbuilders import DataformBuilder
    import airflow  # noqa: F401
    HAS_AIRFLOW = True
except Exception:
    HAS_AIRFLOW = False

PARSING_TASK_ENV = "_AIRFLOW_PARSING_CONTEXT_TASK_ID"


def builder():
    return DataformBuilder(DataformConfig.from_dict({
        "name": "orders_daily_enrichment",
        "schedule": "0 6 * * *",
        "output_assets": ["bq://sales/mart/orders_enriched"],
        "dataform": {
            "project": "data-platform-prod",
            "region": "europe-west1",
            "repository": "sales-transformations",
            "tag": "orders_enriched",
        },
    }))


@unittest.skipUnless(HAS_AIRFLOW, "requires apache-airflow + providers-google")
class DataformBuilderTest(unittest.TestCase):
    def test_whole_dag_has_start_end_and_kind_tasks(self):
        dag = builder().build()
        self.assertEqual({t.task_id for t in dag.tasks},
                         {"start", "compile", "run_dataform", "end"})

    def test_whole_dag_dependencies_are_wired_by_the_subclass(self):
        dag = builder().build()
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("compile", tasks["start"].downstream_task_ids)
        self.assertIn("run_dataform", tasks["compile"].downstream_task_ids)
        self.assertIn("end", tasks["run_dataform"].downstream_task_ids)

    def test_worker_parse_builds_only_the_current_task(self):
        # Simulate the worker parsing the DAG for one task (Cloud Composer).
        os.environ[PARSING_TASK_ENV] = "run_dataform"
        try:
            dag = builder().build()
            self.assertEqual({t.task_id for t in dag.tasks}, {"run_dataform"})
        finally:
            del os.environ[PARSING_TASK_ENV]

    def test_dag_is_instantiated_once(self):
        b = builder()
        self.assertIs(b.build(), b._dag)


if __name__ == "__main__":
    unittest.main()
