#!/usr/bin/env python3
"""Server side of the cross-repo validation request.

A caller (e.g. the central CI/CD) sends a flow's config and its SQL; this validates them
with the library's own ``IngestionConfig.validate_json`` — the single source of truth — and
returns the errors. ``validate_json`` renders the flow.json template (``{{ env }}``) first,
exactly like the runtime ``from_json``, so CI validates the same object Composer builds.
Inputs come as environment variables so it is easy to call from a reusable workflow:

    CONFIG_JSON    the flow.json content (JSON string)
    TRANSFORM_SQL  the transform.sql content (optional)
    CHECK_SQL      the check.sql content (optional)

It prints the errors, writes them to ``$GITHUB_OUTPUT`` (key ``errors``) when present, and
exits non-zero if the config is invalid.
"""
from __future__ import annotations

import os
import pathlib
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from dagbuilders import IngestionConfig


def main() -> int:
    """Materialize the sent SQL into a temp flow dir so the library's file-based validation
    runs unchanged, then validate_json (render {{ env }} then validate — the same path the
    runtime from_json takes). Print the errors, write them to $GITHUB_OUTPUT, and exit
    non-zero when the config is invalid."""
    config_json = os.environ.get("CONFIG_JSON") or "{}"

    with tempfile.TemporaryDirectory() as flow_dir:
        if (os.environ.get("TRANSFORM_SQL") or "").strip():
            pathlib.Path(flow_dir, "transform.sql").write_text(os.environ["TRANSFORM_SQL"])
        if (os.environ.get("CHECK_SQL") or "").strip():
            pathlib.Path(flow_dir, "check.sql").write_text(os.environ["CHECK_SQL"])

        errors = IngestionConfig.validate_json(config_json, base_dir=flow_dir)

    if errors:
        print("Validation FAILED:")
        for err in errors:
            print(f"  - {err}")
    else:
        print("Validation OK")

    github_output = os.environ.get("GITHUB_OUTPUT")
    if github_output:
        with open(github_output, "a") as fh:
            fh.write("errors<<__ERR__\n" + "\n".join(errors) + "\n__ERR__\n")

    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
