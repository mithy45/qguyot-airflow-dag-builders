"""Config-layer tests — pure Python, no Airflow runtime needed."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import DataformConfig  # noqa: E402


def raw(**overrides):
    data = {
        "name": "orders_daily_enrichment",
        "schedule": "0 6 * * *",
        "dataform": {
            "project": "data-platform-prod",
            "region": "europe-west1",
            "repository": "sales-transformations",
            "tag": "orders_enriched",
        },
    }
    data.update(overrides)
    return data


class DataformConfigTest(unittest.TestCase):
    def test_from_dict_maps_nested_dataform_block(self):
        cfg = DataformConfig.from_dict(raw(dataform={
            "project": "p", "region": "europe-west1", "repository": "r",
            "tag": "t", "vars": {"env": "prod"},
        }))
        self.assertEqual(cfg.project, "p")
        self.assertEqual(cfg.region, "europe-west1")
        self.assertEqual(cfg.repository, "r")
        self.assertEqual(cfg.dataform_tag, "t")
        self.assertEqual(cfg.vars, {"env": "prod"})

    def test_missing_project_and_region_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "project"):
            DataformConfig.from_dict(raw(dataform={"repository": "r"}))

    def test_input_and_output_assets(self):
        cfg = DataformConfig.from_dict(raw(
            input_assets=["bq://sales/raw/orders"],
            output_assets=["bq://sales/mart/orders_enriched"],
        ))
        self.assertEqual(cfg.input_assets, ["bq://sales/raw/orders"])
        self.assertEqual(cfg.output_assets, ["bq://sales/mart/orders_enriched"])

    def test_missing_name_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "'name'"):
            DataformConfig.from_dict(raw(name=""))

    def test_missing_repository_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "repository"):
            DataformConfig.from_dict(raw(dataform={}))


if __name__ == "__main__":
    unittest.main()
