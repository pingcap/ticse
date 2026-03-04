import argparse
import importlib.util
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]
AGENT_CORE_PATH = ROOT / "tests/agent/bin/agent_core.py"
AGENT_BIN_PATH = ROOT / "tests/agent/bin/agent"
SPEC = importlib.util.spec_from_file_location("agent_core", AGENT_CORE_PATH)
AGENT_CORE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(AGENT_CORE)


class AgentCoreTests(unittest.TestCase):
    def test_agent_bin_exists_and_is_executable(self) -> None:
        self.assertTrue(AGENT_BIN_PATH.exists(), "tests/agent/bin/agent must exist")
        self.assertTrue(os.access(AGENT_BIN_PATH, os.X_OK), "tests/agent/bin/agent must be executable")

    def test_agent_bin_help(self) -> None:
        proc = subprocess.run(
            [str(AGENT_BIN_PATH), "--help"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(0, proc.returncode, proc.stderr)
        self.assertIn("Minimal agent test framework", proc.stdout)

    def test_parse_suspects_lines(self) -> None:
        raw = """
noise
[1] components/raftstore/src/store/worker.rs:234 - No lock during split
[2] components/raftstore/src/peer.rs:567 - Concurrent merge without barrier
"""
        suspects = AGENT_CORE.parse_suspects_lines(raw, limit=5)
        self.assertEqual(2, len(suspects))
        self.assertEqual(1, suspects[0]["index"])
        self.assertEqual("components/raftstore/src/store/worker.rs", suspects[0]["file"])
        self.assertEqual(234, suspects[0]["line"])
        self.assertIn("No lock", suspects[0]["desc"])

    def test_parse_suspects_lines_limit(self) -> None:
        raw = """
[9] a.rs:1 - a
[8] b.rs:2 - b
[7] c.rs:3 - c
"""
        suspects = AGENT_CORE.parse_suspects_lines(raw, limit=2)
        self.assertEqual(2, len(suspects))
        self.assertEqual([1, 2], [x["index"] for x in suspects])

    def test_parse_suspects_lines_markdown_wrapped_location(self) -> None:
        raw = """
[1] `components/rfstore/src/store/msg.rs:53` - delayed async merge result may target wrong peer
[2] `components/rfstore/src/store/peer_fsm.rs:2208` - stale result can resume merge on new FSM
"""
        suspects = AGENT_CORE.parse_suspects_lines(raw, limit=5)
        self.assertEqual(2, len(suspects))
        self.assertEqual("components/rfstore/src/store/msg.rs", suspects[0]["file"])
        self.assertEqual(53, suspects[0]["line"])

    def test_extract_json_object(self) -> None:
        raw = """
some intro text
{
  "case_id": "S001",
  "test_file_path": "tests/cloud_engine/test_s001.rs"
}
trailing notes
"""
        obj = AGENT_CORE.extract_json_object(raw)
        self.assertEqual("S001", obj["case_id"])
        self.assertEqual("tests/cloud_engine/test_s001.rs", obj["test_file_path"])

    def test_summarize_false_positives(self) -> None:
        entries = [
            {
                "suspect_id": "S001",
                "file": "a.rs",
                "line": 1,
                "reason": "cannot reproduce",
                "fingerprint": "abc",
            },
            {
                "suspect_id": "S002",
                "file": "b.rs",
                "line": 2,
                "reason": "false alarm",
                "fingerprint": "def",
            },
        ]
        out = AGENT_CORE.summarize_false_positives(entries, max_items=1)
        self.assertIn("S001", out)
        self.assertNotIn("S002", out)
        self.assertIn("Known non-bug patterns", out)

    def test_model_provider_defaults_to_claude(self) -> None:
        self.assertEqual("claude", AGENT_CORE.normalize_model_provider(None))
        self.assertEqual("claude", AGENT_CORE.normalize_model_provider("unknown"))
        self.assertEqual("claude", AGENT_CORE.normalize_model_provider("claude"))
        self.assertEqual("codex", AGENT_CORE.normalize_model_provider("codex"))

    def test_llm_base_cmd(self) -> None:
        claude_cmd = AGENT_CORE.llm_base_cmd("claude")
        self.assertGreaterEqual(len(claude_cmd), 4)
        self.assertEqual("claude", claude_cmd[0])
        self.assertIn("-p", claude_cmd)
        self.assertIn("--model", claude_cmd)

        codex_cmd = AGENT_CORE.llm_base_cmd("codex")
        self.assertGreaterEqual(len(codex_cmd), 6)
        self.assertEqual("codex", codex_cmd[0])
        self.assertEqual("exec", codex_cmd[1])

    def test_filter_scan_files_blacklist_only_raft_components(self) -> None:
        paths = [
            "components/raftstore/src/a.rs",
            "components/raftstore-v2/src/b.rs",
            "components/raft_log_engine/src/c.rs",
            "components/rfengine/src/d.rs",
            "./components/rfengine/src/d.rs",
            "components/backup/src/e.rs",
            "components/tidb_query_expr/src/f.rs",
            "tests/cloud_engine/e.rs",
        ]
        out = AGENT_CORE.filter_scan_files(paths)
        self.assertIn("./components/rfengine/src/d.rs", out)
        self.assertIn("./components/backup/src/e.rs", out)
        self.assertIn("./components/tidb_query_expr/src/f.rs", out)
        self.assertIn("./tests/cloud_engine/e.rs", out)
        self.assertFalse(any("raftstore" in x for x in out))
        self.assertFalse(any("raft_log_engine" in x for x in out))

    def test_is_safe_test_output_path(self) -> None:
        ok, reason = AGENT_CORE.is_safe_test_output_path("tests/cloud_engine/test_case.rs", "components/rfengine/src/compact_worker.rs")
        self.assertTrue(ok, reason)

        ok, reason = AGENT_CORE.is_safe_test_output_path(
            "components/rfengine/tests/test_case.rs",
            "components/rfengine/src/compact_worker.rs",
        )
        self.assertTrue(ok, reason)

        ok, reason = AGENT_CORE.is_safe_test_output_path(
            "components/rfengine/src/compact_worker.rs",
            "components/rfengine/src/compact_worker.rs",
        )
        self.assertFalse(ok)
        self.assertIn("suspect", reason)

        ok, reason = AGENT_CORE.is_safe_test_output_path(
            "components/rfengine/src/new_test.rs",
            "components/rfengine/src/compact_worker.rs",
        )
        self.assertFalse(ok)
        self.assertIn("src", reason)

    def test_upsert_false_positive(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "false_positives.json"
            AGENT_CORE.upsert_false_positive(
                path=path,
                entry={
                    "suspect_id": "S001",
                    "file": "x.rs",
                    "line": 10,
                    "fingerprint": "fp1",
                    "reason": "not reproduced",
                },
            )
            AGENT_CORE.upsert_false_positive(
                path=path,
                entry={
                    "suspect_id": "S001",
                    "file": "x.rs",
                    "line": 10,
                    "fingerprint": "fp1",
                    "reason": "still not reproduced",
                },
            )
            data = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(1, len(data))
            self.assertEqual("still not reproduced", data[0]["reason"])

    def test_build_scan_prompt_raises_when_scan_template_missing(self) -> None:
        original = AGENT_CORE.PROMPTS_DIR
        with tempfile.TemporaryDirectory() as td:
            prompts = Path(td)
            (prompts / "system.md").write_text("system\n", encoding="utf-8")
            AGENT_CORE.PROMPTS_DIR = prompts
            with self.assertRaises(FileNotFoundError):
                AGENT_CORE.build_scan_prompt("query", "none")
        AGENT_CORE.PROMPTS_DIR = original

    def test_save_session_appends_session_log(self) -> None:
        original_session_log = getattr(AGENT_CORE, "SESSION_LOG_JSONL", None)
        original_legacy_session = getattr(AGENT_CORE, "LEGACY_SESSION_JSON", None)
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            AGENT_CORE.SESSION_LOG_JSONL = td_path / "session.jsonl"
            AGENT_CORE.LEGACY_SESSION_JSON = td_path / "session.json"
            AGENT_CORE.save_session({"a": 1})
            AGENT_CORE.save_session({"b": 2})
            self.assertTrue(AGENT_CORE.SESSION_LOG_JSONL.exists())
            rows = [json.loads(x) for x in AGENT_CORE.SESSION_LOG_JSONL.read_text(encoding="utf-8").splitlines() if x.strip()]
            self.assertEqual(2, len(rows))
            self.assertEqual(1, rows[0]["patch"]["a"])
            self.assertEqual(2, AGENT_CORE.load_session()["b"])
        if original_session_log is not None:
            AGENT_CORE.SESSION_LOG_JSONL = original_session_log
        if original_legacy_session is not None:
            AGENT_CORE.LEGACY_SESSION_JSON = original_legacy_session

    def test_scan_artifacts_are_versioned_and_case_classified(self) -> None:
        originals = {
            "PROMPTS_DIR": AGENT_CORE.PROMPTS_DIR,
            "WORK_DIR": AGENT_CORE.WORK_DIR,
            "CASES_DIR": AGENT_CORE.CASES_DIR,
            "KNOWLEDGE_DIR": AGENT_CORE.KNOWLEDGE_DIR,
            "FALSE_POSITIVES_JSON": AGENT_CORE.FALSE_POSITIVES_JSON,
            "AGENT_COMMANDS_LOG": AGENT_CORE.AGENT_COMMANDS_LOG,
            "run_codex": AGENT_CORE.run_codex,
        }
        original_scans_dir = getattr(AGENT_CORE, "SCANS_DIR", None)
        original_session_log = getattr(AGENT_CORE, "SESSION_LOG_JSONL", None)
        original_legacy_session = getattr(AGENT_CORE, "LEGACY_SESSION_JSON", None)
        original_suspects_txt = getattr(AGENT_CORE, "SUSPECTS_TXT", None)
        original_suspects_json = getattr(AGENT_CORE, "SUSPECTS_JSON", None)

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            prompts = root / "prompts"
            work = root / "work"
            cases = work / "cases"
            knowledge = root / "knowledge"
            prompts.mkdir(parents=True, exist_ok=True)
            knowledge.mkdir(parents=True, exist_ok=True)

            (prompts / "system.md").write_text("system\n", encoding="utf-8")
            (prompts / "scan.md").write_text("query={query}\n{known_false_positives}\n", encoding="utf-8")
            (knowledge / "false_positives.json").write_text("[]\n", encoding="utf-8")

            AGENT_CORE.PROMPTS_DIR = prompts
            AGENT_CORE.WORK_DIR = work
            AGENT_CORE.CASES_DIR = cases
            AGENT_CORE.KNOWLEDGE_DIR = knowledge
            AGENT_CORE.FALSE_POSITIVES_JSON = knowledge / "false_positives.json"
            AGENT_CORE.AGENT_COMMANDS_LOG = work / "commands.log"
            AGENT_CORE.SCANS_DIR = work / "scans"
            AGENT_CORE.SESSION_LOG_JSONL = work / "session.jsonl"
            AGENT_CORE.LEGACY_SESSION_JSON = work / "session.json"
            AGENT_CORE.SUSPECTS_TXT = work / "suspects.txt"
            AGENT_CORE.SUSPECTS_JSON = work / "suspects.json"

            outputs = [
                "[1] components/a.rs:10 - first run suspect",
                "[1] components/a.rs:10 - second run suspect",
            ]

            def fake_run_codex(
                prompt: str,
                *,
                timeout: int,
                model: str,
                prompt_path: Path | None = None,
                response_path: Path | None = None,
            ) -> dict:
                out = outputs.pop(0)
                if prompt_path:
                    prompt_path.parent.mkdir(parents=True, exist_ok=True)
                    prompt_path.write_text(prompt, encoding="utf-8")
                if response_path:
                    response_path.parent.mkdir(parents=True, exist_ok=True)
                    response_path.write_text(out + "\n", encoding="utf-8")
                return {
                    "cmd": AGENT_CORE.llm_base_cmd(model),
                    "returncode": 0,
                    "stdout": out,
                    "stderr": "",
                    "elapsed_sec": 0.01,
                    "timeout": False,
                    "output": out,
                }

            AGENT_CORE.run_codex = fake_run_codex

            args = argparse.Namespace(query=["scan"], limit=5, llm_timeout=5, model="claude")
            self.assertEqual(0, AGENT_CORE.cmd_scan(args))
            self.assertEqual(0, AGENT_CORE.cmd_scan(args))

            campaign_dir = work / "scans" / "SC-scan"
            scan_dirs = sorted((campaign_dir / "runs").glob("scan-*"))
            self.assertEqual(2, len(scan_dirs))
            self.assertTrue((scan_dirs[0] / "suspects.txt").exists())
            self.assertTrue((scan_dirs[1] / "suspects.txt").exists())
            self.assertTrue((campaign_dir / "suspects.jsonl").exists())
            self.assertFalse((work / "suspects.txt").exists(), "legacy snapshot file should not be overwritten/used")

            case_id = AGENT_CORE.case_id_from_suspect({"file": "components/a.rs", "line": 10})
            case_scan_files = sorted((work / "cases" / case_id / "scans").glob("scan-*.json"))
            self.assertEqual(2, len(case_scan_files))
            descs = [json.loads(x.read_text(encoding="utf-8"))["desc"] for x in case_scan_files]
            self.assertTrue(any("first run suspect" in d for d in descs))
            self.assertTrue(any("second run suspect" in d for d in descs))

        AGENT_CORE.PROMPTS_DIR = originals["PROMPTS_DIR"]
        AGENT_CORE.WORK_DIR = originals["WORK_DIR"]
        AGENT_CORE.CASES_DIR = originals["CASES_DIR"]
        AGENT_CORE.KNOWLEDGE_DIR = originals["KNOWLEDGE_DIR"]
        AGENT_CORE.FALSE_POSITIVES_JSON = originals["FALSE_POSITIVES_JSON"]
        AGENT_CORE.AGENT_COMMANDS_LOG = originals["AGENT_COMMANDS_LOG"]
        AGENT_CORE.run_codex = originals["run_codex"]
        if original_scans_dir is not None:
            AGENT_CORE.SCANS_DIR = original_scans_dir
        if original_session_log is not None:
            AGENT_CORE.SESSION_LOG_JSONL = original_session_log
        if original_legacy_session is not None:
            AGENT_CORE.LEGACY_SESSION_JSON = original_legacy_session
        if original_suspects_txt is not None:
            AGENT_CORE.SUSPECTS_TXT = original_suspects_txt
        if original_suspects_json is not None:
            AGENT_CORE.SUSPECTS_JSON = original_suspects_json


if __name__ == "__main__":
    unittest.main()
