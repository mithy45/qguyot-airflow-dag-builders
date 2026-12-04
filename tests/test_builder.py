"""DAG-building tests — require apache-airflow (3.x) + providers-google/standard.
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


def builder(**dataform_overrides):
    dataform = {
        "project": "data-platform-prod",
        "region": "europe-west1",
        "repository": "sales-transformations",
        "tag": "orders_enriched",
    }
    dataform.update(dataform_overrides)
    return DataformBuilder(DataformConfig.from_dict({
        "name": "orders_daily_enrichment",
        "schedule": "0 6 * * *",
        "output_assets": ["bq://sales/mart/orders_enriched"],
        "dataform": dataform,
    }))


@unittest.skipUnless(HAS_AIRFLOW, "requires apache-airflow + providers")
class DataformBuilderTest(unittest.TestCase):
    def test_whole_dag_without_validation(self):
        dag = builder().build()
        self.assertEqual({t.task_id for t in dag.tasks},
                         {"start", "compile", "run_dataform", "end"})
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("compile", tasks["start"].downstream_task_ids)
        self.assertIn("run_dataform", tasks["compile"].downstream_task_ids)
        self.assertIn("end", tasks["run_dataform"].downstream_task_ids)

    def test_validation_adds_a_task_and_reroutes_dependencies(self):
        dag = builder(enable_validation=True).build()
        tasks = {t.task_id: t for t in dag.tasks}
        self.assertIn("validate", tasks)
        self.assertIn("validate", tasks["compile"].downstream_task_ids)
        self.assertIn("run_dataform", tasks["validate"].downstream_task_ids)
        # compile no longer points straight at run_dataform
        self.assertNotIn("run_dataform", tasks["compile"].downstream_task_ids)

    def test_task_ids_property_is_conditional(self):
        self.assertEqual(builder().task_ids, ["compile", "run_dataform"])
        self.assertEqual(builder(enable_validation=True).task_ids,
                         ["compile", "validate", "run_dataform"])

    def test_worker_parse_builds_only_the_current_task(self):
        os.environ[PARSING_TASK_ENV] = "run_dataform"
        try:
            dag = builder().build()
            self.assertEqual({t.task_id for t in dag.tasks}, {"run_dataform"})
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
