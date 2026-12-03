import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import DataformDagBuilder  # noqa: E402


def base_config(**overrides):
    config = {
        "name": "orders_daily_enrichment",
        "schedule": "0 6 * * *",
        "dataform": {"repository": "sales-transformations", "tag": "orders_enriched"},
    }
    config.update(overrides)
    return config


def run_task(plan):
    return next(t for t in plan.tasks if t.id == "run_dataform")


class DataformDagBuilderTest(unittest.TestCase):
    def test_minimal_flow_has_core_tasks(self):
        plan = DataformDagBuilder(base_config()).build()
        self.assertEqual(
            plan.task_ids(),
            ["start", "run_dataform", "record_success", "record_failure"],
        )
        # the run always has both a success and a failure branch
        self.assertIn(("run_dataform", "record_success"), plan.edges)
        self.assertIn(("run_dataform", "record_failure"), plan.edges)

    def test_cron_schedule_when_no_input_assets(self):
        plan = DataformDagBuilder(base_config()).build()
        self.assertEqual(plan.schedule, "0 6 * * *")
        self.assertEqual(plan.input_assets, [])

    def test_input_assets_drive_scheduling_and_drop_the_cron(self):
        plan = DataformDagBuilder(base_config(input_assets=["bq://sales/raw/orders"])).build()
        # data-aware scheduling takes over: no cron
        self.assertIsNone(plan.schedule)
        self.assertEqual(plan.input_assets, ["bq://sales/raw/orders"])

    def test_output_assets_are_carried_by_the_run_task(self):
        plan = DataformDagBuilder(base_config(output_assets=["bq://sales/mart/orders_enriched"])).build()
        self.assertEqual(
            run_task(plan).params["output_assets"],
            ["bq://sales/mart/orders_enriched"],
        )

    def test_missing_repository_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "dataform.repository"):
            DataformDagBuilder({"name": "x", "dataform": {}}).build()

    def test_missing_name_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "'name'"):
            DataformDagBuilder({"dataform": {"repository": "r"}}).build()


if __name__ == "__main__":
    unittest.main()
