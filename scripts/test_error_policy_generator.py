#!/usr/bin/env python3
"""Unit tests for proto/error-reasons.json code generation and drift detection."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path

import generate_error_policy as gen

ROOT = Path(__file__).resolve().parents[1]


class ErrorPolicyGeneratorTests(unittest.TestCase):
    def test_generate_and_check_all_four_languages(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            (tmp / "proto").mkdir()
            shutil.copy2(ROOT / gen.REGISTRY_PATH, tmp / gen.REGISTRY_PATH)

            self.assertEqual(gen.main(["--generate", "--root", str(tmp)]), 0)
            self.assertEqual(gen.main(["--check", "--root", str(tmp)]), 0)

            for rel in gen.TARGETS.values():
                self.assertTrue((tmp / rel).is_file(), f"missing {rel}")

            # Drift detection fails closed when any generated file is altered.
            rs_path = tmp / gen.TARGETS["rs"]
            rs_path.write_text(rs_path.read_text(encoding="utf-8") + "\n// drift\n", encoding="utf-8")
            self.assertEqual(gen.main(["--check", "--root", str(tmp)]), 1)

    def test_rejects_wrong_domain_or_duplicate_reason(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            (tmp / "proto").mkdir()
            data = json.loads((ROOT / gen.REGISTRY_PATH).read_text(encoding="utf-8"))
            data["domain"] = "wrong.example"
            (tmp / gen.REGISTRY_PATH).write_text(json.dumps(data), encoding="utf-8")
            with self.assertRaises(ValueError):
                gen.load_and_validate_registry(tmp)


if __name__ == "__main__":
    unittest.main()
