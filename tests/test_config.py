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
        "project": "data-platform-prod",
        "dataset": "crm_raw",
        "table": "customers",
        "source_bucket": "data-platform-landing",
        "source_objects": ["crm/customers/*.json"],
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
    CHECK_SQL = "SELECT COUNT(*) > 0 FROM `p.d.t`"

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        Path(self.base, "check.sql").write_text(self.CHECK_SQL)

    def tearDown(self):
        self._tmp.cleanup()

    def test_from_dict_maps_nested_ingestion_block(self):
        cfg = IngestionConfig.from_dict(raw(ingestion=ingestion_block(source_format="CSV")))
        self.assertEqual(cfg.project, "data-platform-prod")
        self.assertEqual(cfg.dataset, "crm_raw")
        self.assertEqual(cfg.table, "customers")
        self.assertEqual(cfg.source_bucket, "data-platform-landing")
        self.assertEqual(cfg.source_format, "CSV")

    def test_output_asset_is_never_configured(self):
        cfg = IngestionConfig.from_dict(raw())
        # The output Asset is derived from `name` by the builder, not stored on the config.
        self.assertFalse(hasattr(cfg, "output_assets"))

    def test_missing_dataset_and_table_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "dataset"):
            IngestionConfig.from_dict(raw(ingestion={"project": "p", "source_bucket": "b"}))

    def test_missing_name_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "'name'"):
            IngestionConfig.from_dict(raw(name=""))

    def test_missing_source_bucket_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "source_bucket"):
            IngestionConfig.from_dict(raw(ingestion={
                "project": "p", "dataset": "d", "table": "t",
            }))

    def test_enable_check_reads_the_sql_content_once_into_memory(self):
        cfg = IngestionConfig.from_dict(raw(ingestion=ingestion_block(enable_check=True)), base_dir=self.base)
        self.assertTrue(cfg.enable_check)
        # The content is stored on the config — no path is kept.
        self.assertEqual(cfg.check_sql, self.CHECK_SQL)
        self.assertFalse(hasattr(cfg, "check_sql_path"))

    def test_sql_content_survives_the_file_disappearing(self):
        cfg = IngestionConfig.from_dict(raw(ingestion=ingestion_block(enable_check=True)), base_dir=self.base)
        Path(self.base, "check.sql").unlink()  # the file is gone at "build time"
        self.assertEqual(cfg.check_sql, self.CHECK_SQL)  # still available from memory

    def test_resources_block_is_mapped(self):
        cfg = IngestionConfig.from_dict(raw(resources={
            "pool": "heavy_pool", "priority_weight": 10, "weight_rule": "absolute",
            "queue": "heavy", "max_active_tasks": 8, "max_active_runs": 1,
        }))
        self.assertEqual(cfg.pool, "heavy_pool")
        self.assertEqual(cfg.priority_weight, 10)
        self.assertEqual(cfg.weight_rule, "absolute")
        self.assertEqual(cfg.queue, "heavy")
        self.assertEqual(cfg.max_active_tasks, 8)
        self.assertEqual(cfg.max_active_runs, 1)

    def test_resources_default_to_none_when_absent(self):
        cfg = IngestionConfig.from_dict(raw())
        self.assertIsNone(cfg.pool)
        self.assertIsNone(cfg.priority_weight)
        self.assertIsNone(cfg.max_active_runs)

    def test_enable_check_without_a_flow_dir_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "check.sql"):
            IngestionConfig.from_dict(raw(ingestion=ingestion_block(enable_check=True)))

    def test_enable_check_with_a_missing_check_sql_is_rejected(self):
        with tempfile.TemporaryDirectory() as empty:
            with self.assertRaisesRegex(ValueError, "check.sql"):
                IngestionConfig.from_dict(raw(ingestion=ingestion_block(enable_check=True)), base_dir=empty)

    def test_direct_construction_with_enable_check_but_no_sql_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "check.sql"):
            IngestionConfig(name="f", project="p", dataset="d", table="t",
                            source_bucket="b", enable_check=True)


if __name__ == "__main__":
    unittest.main()
