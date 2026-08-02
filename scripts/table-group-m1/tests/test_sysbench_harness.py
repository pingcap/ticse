#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import sys
import unittest


SCRIPT_DIR = Path(__file__).resolve().parents[1]
HARNESS_DIR = SCRIPT_DIR / "sysbench"
SPEC = importlib.util.spec_from_file_location(
    "sysbench_harness", HARNESS_DIR / "sysbench_harness.py"
)
assert SPEC is not None and SPEC.loader is not None
sysbench_harness = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = sysbench_harness
SPEC.loader.exec_module(sysbench_harness)


class SysbenchHarnessTest(unittest.TestCase):
    def test_manifest_pins_exactly_ten_workloads_and_common_source(self) -> None:
        manifest = json.loads((HARNESS_DIR / "manifest.json").read_text())
        workloads = set(manifest["files"]) - {"oltp_common.lua"}

        self.assertEqual(10, len(workloads))
        self.assertEqual(workloads, set(manifest["event_sql_contract"]))
        self.assertEqual(
            "ebf1c90da05dea94648165e4f149abc20c979557",
            manifest["source_commit"],
        )
        self.assertEqual(
            "84373141a915b05c5542f719140481c5d21975b92124c8019e5ab63f7af9845c",
            manifest["binary_sha256"],
        )
        self.assertEqual(
            set(manifest["files"]) | {"prepare.lua"},
            set(manifest["generated_sha256"]),
        )

    def test_insert_normalization_allows_only_one_table_assignment(self) -> None:
        upstream = '''function event()
   local table_name = "sbtest" .. sysbench.rand.uniform(1, sysbench.opt.tables)
   con:query(table_name)
end
'''
        generated = '''function event()
   local table_name = "sbtest" .. worker_table_num
   con:query(table_name)
end
'''

        self.assertEqual(
            sysbench_harness.normalize_insert_table_assignment(upstream),
            sysbench_harness.normalize_insert_table_assignment(generated),
        )

    def test_bulk_compatibility_keeps_one_buffer_append_per_event(self) -> None:
        source = '''function event()
   if cursize == 0 then
      con:bulk_insert_init("INSERT")
   end
   cursize = cursize + 1
   con:bulk_insert_next("(1,1,'','')")
end
'''

        self.assertEqual(
            ["bulk_insert_init", "bulk_insert_next"],
            sysbench_harness.connection_calls(source),
        )
        self.assertNotIn("con:query", source)

    def test_prepare_uses_exact_schema_and_bounded_thousand_row_batches(self) -> None:
        source = (HARNESS_DIR / "prepare.lua").read_text()

        self.assertIn("local load_batch_rows = 1000", source)
        self.assertIn("PRIMARY KEY (id)", source)
        self.assertIn("INDEX k_%d (k)", source)
        self.assertIn("INSERT INTO sbtest%d (id, k, c, pad) VALUES %s", source)
        self.assertNotIn("AUTO_INCREMENT", source)
        self.assertNotIn("CREATE INDEX", source)

    def test_create_database_routes_before_ddl(self) -> None:
        source = (HARNESS_DIR / "prepare.lua").read_text()

        self.assertRegex(
            source,
            r"(?s)local function create_database\(\).*"
            r"route_table\(connection, 1\)\s+"
            r'connection:query\("CREATE DATABASE sbtest"\)',
        )

    def test_prepare_ddl_stays_on_catalog_fragment_zero(self) -> None:
        source = (HARNESS_DIR / "prepare.lua").read_text()

        self.assertRegex(
            source,
            r"(?s)local function prepare_ddl\(\).*"
            r"local connection = connect\(\)\s+"
            r"route_table\(connection, 1\)\s+"
            r"for table_num = 1, sysbench\.opt\.tables do.*"
            r"create_table\(connection, table_num\)\s+end\s+"
            r"connection:disconnect\(\)",
        )
        self.assertRegex(
            source,
            r"local function create_table\(connection, table_num\)\s+"
            r"connection:query",
        )


if __name__ == "__main__":
    unittest.main()
