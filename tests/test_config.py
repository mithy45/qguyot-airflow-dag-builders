"""Config-layer tests — pure Python, no Airflow runtime needed."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import IngestionConfig  # noqa: E402


def raw(**overrides):
    data = {
        "name": "customers_daily_ingest",
        "schedule": "0 5 * * *",
        "ingestion": {
            "project": "data-platform-prod",
            "dataset": "crm_raw",
            "table": "customers",
            "source_bucket": "data-platform-landing",
            "source_objects": ["crm/customers/*.json"],
        },
    }
    data.update(overrides)
    return data


class IngestionConfigTest(unittest.TestCase):
    def test_from_dict_maps_nested_ingestion_block(self):
        cfg = IngestionConfig.from_dict(raw(ingestion={
            "project": "p", "dataset": "d", "table": "t",
            "source_bucket": "b", "source_objects": ["x/*.csv"],
            "source_format": "CSV", "enable_check": True,
        }))
        self.assertEqual(cfg.project, "p")
        self.assertEqual(cfg.dataset, "d")
        self.assertEqual(cfg.table, "t")
        self.assertEqual(cfg.source_bucket, "b")
        self.assertEqual(cfg.source_objects, ["x/*.csv"])
        self.assertEqual(cfg.source_format, "CSV")
        self.assertTrue(cfg.enable_check)

    def test_missing_dataset_and_table_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "dataset"):
            IngestionConfig.from_dict(raw(ingestion={"project": "p", "source_bucket": "b"}))

    def test_input_and_output_assets(self):
        cfg = IngestionConfig.from_dict(raw(
            input_assets=["bq://crm/raw/events"],
            output_assets=["bq://crm/raw/customers"],
        ))
        self.assertEqual(cfg.input_assets, ["bq://crm/raw/events"])
        self.assertEqual(cfg.output_assets, ["bq://crm/raw/customers"])

    def test_missing_name_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "'name'"):
            IngestionConfig.from_dict(raw(name=""))

    def test_missing_source_bucket_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "source_bucket"):
            IngestionConfig.from_dict(raw(ingestion={
                "project": "p", "dataset": "d", "table": "t",
            }))


if __name__ == "__main__":
    unittest.main()
