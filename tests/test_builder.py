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
    def test_whole_dag_has_start_end_and_pattern_tasks(self):
        dag = builder().build()
        self.assertEqual({t.task_id for t in dag.tasks},
                         {"start", "compile", "run_dataform", "end"})

    def test_whole_dag_is_chained_start_to_end(self):
        dag = builder().build()
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("compile", tasks["start"].downstream_task_ids)
        self.assertIn("run_dataform", tasks["compile"].downstream_task_ids)
        self.assertIn("end", tasks["run_dataform"].downstream_task_ids)

    def test_build_single_task_builds_only_that_task(self):
        dag = builder().build(task_id="run_dataform")
        self.assertEqual({t.task_id for t in dag.tasks}, {"run_dataform"})


if __name__ == "__main__":
    unittest.main()
