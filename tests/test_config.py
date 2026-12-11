"""Config-layer tests — pure Python, no Airflow runtime needed."""
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import DagConfig, IngestionConfig  # noqa: E402

try:
    import jinja2  # noqa: F401
    HAS_JINJA = True
except Exception:
    HAS_JINJA = False


def ingestion_block(**overrides):
    block = {
        "bucket": "landing-zone",
        "glob": "crm/customers/dt=*/*.jsonl",
        "file_format": "NEWLINE_DELIMITED_JSON",
        "target": {"project": "data-platform-prod", "dataset": "crm", "table": "customers_raw"},
        "sql_params": {
            "target": {"project": "data-platform-prod", "dataset": "crm", "table": "customers"},
            "source": {"project": "data-platform-prod", "dataset": "crm", "table": "customers_raw_*"},
        },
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
        "INSERT INTO `{{ params.target.project }}.{{ params.target.dataset }}.{{ params.target.table }}` "
        "SELECT * FROM `{{ params.source.project }}.{{ params.source.dataset }}.{{ params.source.table }}`"
    )
    CHECK_SQL = (
        "SELECT COUNT(*) > 0 FROM "
        "`{{ params.target.project }}.{{ params.target.dataset }}.{{ params.target.table }}`"
    )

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

    def test_sql_params_are_passed_through_verbatim(self):
        cfg = IngestionConfig.from_dict(raw(), base_dir=self.base)
        self.assertEqual(cfg.sql_params, {
            "target": {"project": "data-platform-prod", "dataset": "crm", "table": "customers"},
            "source": {"project": "data-platform-prod", "dataset": "crm", "table": "customers_raw_*"},
        })

    def test_target_is_passed_through_verbatim(self):
        cfg = IngestionConfig.from_dict(raw(), base_dir=self.base)
        self.assertEqual(cfg.target,
                          {"project": "data-platform-prod", "dataset": "crm", "table": "customers_raw"})

    def test_missing_load_raw_target_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "'target' needs"):
            IngestionConfig.from_dict(raw(ingestion=ingestion_block(
                target={"project": "data-platform-prod", "dataset": "crm", "table": ""}
            )), base_dir=self.base)

    def test_transform_sql_is_read_once_into_memory(self):
        cfg = IngestionConfig.from_dict(raw(), base_dir=self.base)
        self.assertEqual(cfg.transform_sql, self.TRANSFORM_SQL)
        Path(self.base, "transform.sql").unlink()
        self.assertEqual(cfg.transform_sql, self.TRANSFORM_SQL)

    def test_sql_params_is_not_validated(self):
        """Wrong/incomplete sql_params is the flow's problem, not the config's — it's
        injected into the SQL as-is, no shape is enforced here."""
        cfg = IngestionConfig.from_dict(raw(ingestion=ingestion_block(sql_params={
            "target": {"project": "data-platform-prod"},
        })), base_dir=self.base)
        self.assertEqual(cfg.sql_params, {"target": {"project": "data-platform-prod"}})

    def test_missing_bucket_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "bucket"):
            IngestionConfig.from_dict(raw(ingestion=ingestion_block(bucket="")), base_dir=self.base)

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
        self.assertIn("'target' needs", errors[0])

    def test_base_dagconfig_from_dict_is_abstract(self):
        """The base class declares the contract but leaves from_dict to each kind."""
        with self.assertRaises(NotImplementedError):
            DagConfig.from_dict({"name": "x"})

    @unittest.skipUnless(HAS_JINJA, "validate_json renders {{ env }} with jinja2")
    def test_validate_json_renders_env_then_validates(self):
        """{{ env }} -> "dev"; a config valid once rendered has no errors."""
        text = json.dumps(raw(ingestion=ingestion_block(
            target={"project": "data-platform-{{ env }}", "dataset": "crm", "table": "customers_raw"}
        )))
        self.assertEqual(IngestionConfig.validate_json(text, base_dir=self.base), [])

    @unittest.skipUnless(HAS_JINJA, "validate_json renders {{ env }} with jinja2")
    def test_validate_json_reports_invalid_json(self):
        errors = IngestionConfig.validate_json("{ not json }", base_dir=self.base)
        self.assertTrue(errors)
        self.assertIn("invalid after templating", errors[0])

    def test_validate_reports_every_error_at_once(self):
        """Not fail-fast: a flow broken on several fronts gets all its errors in one pass,
        not one-at-a-time."""
        errors = IngestionConfig.validate(
            raw(name="", ingestion=ingestion_block(bucket="", target={})), base_dir=self.base
        )
        joined = "\n".join(errors)
        self.assertIn("'name'", joined)
        self.assertIn("'bucket'", joined)
        self.assertIn("'target' needs", joined)
        self.assertGreaterEqual(len(errors), 3)


if __name__ == "__main__":
    unittest.main()
