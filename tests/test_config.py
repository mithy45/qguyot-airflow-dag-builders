"""Config-layer tests — pure Python, no Airflow runtime needed."""
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import IngestionConfig  # noqa: E402


def ingestion_block(**overrides):
    block = {
        "bucket": "landing-zone",
        "glob": "crm/customers/dt=*/*.jsonl",
        "file_format": "NEWLINE_DELIMITED_JSON",
        "target": {"project": "data-platform-prod", "dataset": "crm", "table": "customers"},
        "params": {"raw": "data-platform-prod.crm.customers_raw"},
    }
    block.update(overrides)
    return block


def raw(**overrides):
    data = {
        "name": "customers_daily_ingest",
        "schedule": "0 5 * * *",
        "ingestion": ingestion_block(),
    }
    data.update(overrides)
    return data


class IngestionConfigTest(unittest.TestCase):
    TRANSFORM_SQL = (
        "INSERT INTO `{{ params.project }}.{{ params.dataset }}.{{ params.table }}` "
        "SELECT * FROM `{{ params.raw }}_*`"
    )
    CHECK_SQL = "SELECT COUNT(*) > 0 FROM `{{ params.project }}.{{ params.dataset }}.{{ params.table }}`"

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        Path(self.base, "transform.sql").write_text(self.TRANSFORM_SQL)
        Path(self.base, "check.sql").write_text(self.CHECK_SQL)

    def tearDown(self):
        self._tmp.cleanup()

    def test_from_dict_maps_the_ingestion_block(self):
        cfg = IngestionConfig.from_dict(raw(), base_dir=self.base)
        self.assertEqual(cfg.bucket, "landing-zone")
        self.assertEqual(cfg.glob, "crm/customers/dt=*/*.jsonl")
        self.assertEqual(cfg.file_format, "NEWLINE_DELIMITED_JSON")
        self.assertEqual(cfg.project, "data-platform-prod")
        self.assertEqual(cfg.dataset, "crm")
        self.assertEqual(cfg.table, "customers")

    def test_target_is_derived(self):
        cfg = IngestionConfig.from_dict(raw(), base_dir=self.base)
        self.assertEqual(cfg.target, "data-platform-prod.crm.customers")

    def test_params_are_passed_through_verbatim(self):
        cfg = IngestionConfig.from_dict(raw(), base_dir=self.base)
        self.assertEqual(cfg.params, {"raw": "data-platform-prod.crm.customers_raw"})

    def test_transform_sql_is_read_once_into_memory(self):
        cfg = IngestionConfig.from_dict(raw(), base_dir=self.base)
        self.assertEqual(cfg.transform_sql, self.TRANSFORM_SQL)
        Path(self.base, "transform.sql").unlink()
        self.assertEqual(cfg.transform_sql, self.TRANSFORM_SQL)

    def test_missing_table_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "table"):
            IngestionConfig.from_dict(raw(ingestion=ingestion_block(
                target={"project": "data-platform-prod", "dataset": "crm", "table": ""}
            )), base_dir=self.base)

    def test_missing_bucket_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "bucket"):
            IngestionConfig.from_dict(raw(ingestion=ingestion_block(bucket="")), base_dir=self.base)

    def test_missing_raw_param_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "params.raw"):
            IngestionConfig.from_dict(raw(ingestion=ingestion_block(params={})), base_dir=self.base)

    def test_missing_name_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "'name'"):
            IngestionConfig.from_dict(raw(name=""), base_dir=self.base)

    def test_transform_sql_is_required(self):
        with tempfile.TemporaryDirectory() as empty:
            with self.assertRaisesRegex(ValueError, "transform.sql"):
                IngestionConfig.from_dict(raw(), base_dir=empty)

    def test_enable_check_requires_check_sql(self):
        with tempfile.TemporaryDirectory() as only_transform:
            Path(only_transform, "transform.sql").write_text(self.TRANSFORM_SQL)
            with self.assertRaisesRegex(ValueError, "check.sql"):
                IngestionConfig.from_dict(raw(ingestion=ingestion_block(enable_check=True)), base_dir=only_transform)

    def test_resources_block_is_mapped(self):
        cfg = IngestionConfig.from_dict(raw(resources={
            "pool": "heavy_pool", "priority_weight": 10, "max_active_runs": 1,
        }), base_dir=self.base)
        self.assertEqual(cfg.pool, "heavy_pool")
        self.assertEqual(cfg.priority_weight, 10)
        self.assertEqual(cfg.max_active_runs, 1)

    def test_output_asset_is_never_configured(self):
        cfg = IngestionConfig.from_dict(raw(), base_dir=self.base)
        self.assertFalse(hasattr(cfg, "output_assets"))

    def test_validate_returns_no_errors_for_a_valid_flow(self):
        self.assertEqual(IngestionConfig.validate(raw(), base_dir=self.base), [])

    def test_validate_returns_errors_for_a_bad_flow(self):
        errors = IngestionConfig.validate(raw(ingestion=ingestion_block(
            target={"project": "data-platform-prod", "dataset": "crm", "table": ""}
        )), base_dir=self.base)
        self.assertTrue(errors)
        self.assertIn("table", errors[0])


if __name__ == "__main__":
    unittest.main()
