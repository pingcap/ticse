# Copyright 2026 PingCAP, Inc.
"""Check field-preserving TCMS submission and restart handling without allocating resources."""

import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from test_harness import initial, run


PR = "https://github.com/tidbcloud/cloud-storage-engine/pull/6381"


class SubmissionTests(unittest.TestCase):
    def experiment(self, directory):
        output, _, _ = initial(directory)
        return run.Experiment(output)

    def response(self, experiment, *, dryrun=False):
        value = copy.deepcopy(experiment.plan_request())
        value.pop("priority")  # Priority belongs to the execution, not the saved plan.
        value["name"] += "@one_shot"
        if dryrun:
            value["waitTimeout"] = 0
        value["testbed"]["hooks"] = {}
        value["id"] = 0 if dryrun else 777
        value["planExecutionURL"] = "https://tcms.pingcap.net/dashboard/executions/plan/" + ("0" if dryrun else "123")
        return value

    def journal(self, experiment):
        journal = {"phase": "submitted", "submission": "tcms-json", "at": run.utc(),
                   "run_id": experiment.identity["run_id"],
                   "plan_id": 777, "execution_id": 123,
                   "manifest_sha256": hashlib.sha256((experiment.directory / "testbed.json").read_bytes()).hexdigest()}
        experiment.save("allocation.json", journal)
        experiment.save("submission-request.json", experiment.plan_request())
        return journal

    @staticmethod
    def execution():
        return {"id": 123, "plan": {"id": 777}, "resourcepoolID": 240005, "priority": 50}

    def test_dryrun_preserves_the_complete_manifest_without_an_allocation(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            response = self.response(exp, dryrun=True)
            with mock.patch.object(exp, "api", return_value=response) as api:
                result = exp.dryrun()
            self.assertEqual(result, {"verified": True, "allocated": False,
                                      "creation_wait_timeout": "60m", "creation_retry_count": 0})
            self.assertEqual(api.call_args.args[2], "/api/v1/plans?dryrun=true")
            manifest = json.loads((exp.directory / "testbed.json").read_text())
            self.assertEqual(api.call_args.args[3]["testbed"], manifest)
            self.assertFalse((exp.directory / "allocation.json").exists())
            self.assertEqual((exp.directory / "submission-dryrun.json").stat().st_mode & 0o777, 0o600)

    def test_changed_dryrun_fields_refuse_submission_before_creating_a_journal(self):
        mutations = [
            lambda value: value["testbed"].pop("creationRetryCnt"),
            lambda value: value["testbed"].update(creationRetryCnt=False),
            lambda value: value["testbed"].update(creationWaitTimeout="30m0s"),
            lambda value: value["testbed"]["items"].pop(),
            lambda value: value["steps"][0].update(caseName="another-case"),
            lambda value: value.update(name="another-plan@one_shot"),
        ]
        for mutate in mutations:
            with self.subTest(mutation=mutate), tempfile.TemporaryDirectory() as raw:
                exp = self.experiment(Path(raw))
                response = self.response(exp, dryrun=True)
                mutate(response)
                with mock.patch.object(exp, "preflight"), mock.patch.object(exp, "api", return_value=response) as api, \
                        self.assertRaisesRegex(RuntimeError, "submitted plan"):
                    exp.create(PR)
                self.assertEqual(api.call_count, 1)
                self.assertEqual(api.call_args.args[2], "/api/v1/plans?dryrun=true")
                self.assertFalse((exp.directory / "allocation.json").exists())

    def test_create_posts_once_and_journals_the_response_before_takeover(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            calls = []

            def api(base, method, path, body):
                calls.append(path)
                self.assertEqual(method, "POST")
                self.assertEqual(body["testbed"]["creationRetryCnt"], 0)
                self.assertEqual(body["testbed"]["creationWaitTimeout"], "60m")
                self.assertEqual(body["priority"], 50)
                if path.endswith("dryrun=false"):
                    journal = json.loads((exp.directory / "allocation.json").read_text())
                    self.assertEqual(journal["phase"], "submission-started")
                    self.assertEqual(journal["submission"], "tcms-json")
                return self.response(exp, dryrun=path.endswith("dryrun=true"))

            def adopt():
                journal = json.loads((exp.directory / "allocation.json").read_text())
                self.assertEqual((journal["plan_id"], journal["execution_id"]), (777, 123))
                self.assertTrue((exp.directory / "submission-response.json").exists())

            with mock.patch.object(exp, "preflight"), mock.patch.object(exp, "api", side_effect=api), \
                    mock.patch.object(exp, "adopt", side_effect=adopt), \
                    mock.patch.object(run.subprocess, "Popen") as popen:
                exp.create(PR)
            self.assertEqual(calls, ["/api/v1/plans?dryrun=true", "/api/v1/plans?dryrun=false"])
            popen.assert_not_called()

    def test_lost_post_response_keeps_the_journal_and_forbids_another_create(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            replies = [self.response(exp, dryrun=True), TimeoutError("response lost after submission")]
            with mock.patch.object(exp, "preflight"), mock.patch.object(exp, "api", side_effect=replies) as api:
                with self.assertRaises(TimeoutError):
                    exp.create(PR)
                with self.assertRaisesRegex(RuntimeError, "already submitted"):
                    exp.create(PR)
                self.assertEqual(api.call_count, 2)
            with self.assertRaisesRegex(RuntimeError, "outcome is unknown"):
                exp.adopt()
            journal = json.loads((exp.directory / "allocation.json").read_text())
            self.assertEqual(journal["phase"], "submission-started")

    def test_restart_recovers_the_saved_response_without_repeating_post(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            journal = self.journal(exp)
            journal.pop("plan_id")
            journal.pop("execution_id")
            journal["phase"] = "submission-started"
            exp.save("allocation.json", journal)
            exp.save("submission-response.json", self.response(exp))

            def tcms(path):
                if path == "/api/v1/plans/777":
                    return self.response(exp)
                if path == "/api/v1/plan-executions/123":
                    return {**self.execution(), "status": "ERROR"}
                if path.startswith("/api/v1/testbeds/info?"):
                    return {"total": 0, "data": []}
                raise AssertionError("unexpected TCMS request")

            with mock.patch.object(exp, "tcms", side_effect=tcms), mock.patch.object(exp, "api") as api, \
                    self.assertRaisesRegex(RuntimeError, "allocation failed"):
                exp.adopt()
            api.assert_not_called()
            saved = json.loads((exp.directory / "allocation.json").read_text())
            self.assertEqual((saved["plan_id"], saved["execution_id"]), (777, 123))
            self.assertTrue(json.loads((exp.directory / "submission-contract.json").read_text())["verified"])

    def test_persisted_contract_accepts_only_the_original_execution_and_priority(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            journal = self.journal(exp)
            with mock.patch.object(exp, "tcms", side_effect=[self.response(exp), self.execution()]):
                exp.verify_creation_contract(journal)
            proof = json.loads((exp.directory / "submission-contract.json").read_text())
            self.assertEqual(proof["creation_retry_count"], 0)
            self.assertEqual(proof["priority"], 50)
            self.assertEqual((exp.directory / "submitted-plan.json").stat().st_mode & 0o777, 0o600)

    def test_resumed_pending_observation_keeps_its_original_deadline(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            journal = self.journal(exp)
            journal["at"] = (run.dt.datetime.now(run.dt.timezone.utc) - run.dt.timedelta(hours=2)).isoformat()
            exp.save("allocation.json", journal)

            def tcms(path):
                if path == "/api/v1/plans/777":
                    return self.response(exp)
                if path == "/api/v1/plan-executions/123":
                    return {**self.execution(), "status": "PENDING"}
                if path.startswith("/api/v1/testbeds/info?"):
                    return {"total": 0, "data": []}
                raise AssertionError("unexpected TCMS request")

            with mock.patch.object(exp, "tcms", side_effect=tcms), \
                    mock.patch.object(run.time, "sleep", side_effect=AssertionError("observation deadline reset")), \
                    self.assertRaisesRegex(RuntimeError, "allocation timed out"):
                exp.adopt()

    def test_changed_persisted_fields_refuse_takeover(self):
        mutations = [
            lambda plan, execution: plan["testbed"].pop("creationRetryCnt"),
            lambda plan, execution: plan["testbed"].update(creationWaitTimeout="30m0s"),
            lambda plan, execution: plan.update(id=778),
            lambda plan, execution: plan.update(waitTimeout=3600),
            lambda plan, execution: execution.update(id=124),
            lambda plan, execution: execution["plan"].update(id=778),
            lambda plan, execution: execution.update(resourcepoolID=1),
            lambda plan, execution: execution.update(priority=100),
        ]
        for mutate in mutations:
            with self.subTest(mutation=mutate), tempfile.TemporaryDirectory() as raw:
                exp = self.experiment(Path(raw))
                journal = self.journal(exp)
                plan, execution = self.response(exp), self.execution()
                mutate(plan, execution)
                with mock.patch.object(exp, "tcms", side_effect=[plan, execution]), self.assertRaises(RuntimeError):
                    exp.verify_creation_contract(journal)
                self.assertFalse((exp.directory / "submission-contract.json").exists())

    def test_request_journal_changes_refuse_takeover_before_cluster_access(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            journal = self.journal(exp)
            request = exp.plan_request()
            request["priority"] = 100
            exp.save("submission-request.json", request)
            with mock.patch.object(exp, "tcms") as tcms, self.assertRaisesRegex(RuntimeError, "journal changed"):
                exp.verify_creation_contract(journal)
            tcms.assert_not_called()

    def test_submission_identity_rejects_foreign_urls_and_dryrun_ids(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            for patch in [{"id": True}, {"id": 0}, {"planExecutionURL": "https://other.invalid/dashboard/executions/plan/123"},
                          {"planExecutionURL": "https://tcms.pingcap.net/dashboard/executions/plan/0"},
                          {"planExecutionURL": "https://tcms.pingcap.net/dashboard/executions/plan/123?other=1"}]:
                with self.subTest(patch=patch), self.assertRaises(RuntimeError):
                    exp.submission_ids({**self.response(exp), **patch})
            with self.assertRaises(RuntimeError):
                exp.submission_ids(self.response(exp), dryrun=True)

    def test_creation_contract_refuses_enabled_retries_and_elevated_priority(self):
        with tempfile.TemporaryDirectory() as raw:
            exp = self.experiment(Path(raw))
            original = json.loads((exp.directory / "testbed.json").read_text())
            for retry in [None, False, 1, 5]:
                exp.save("testbed.json", {**original, "creationRetryCnt": retry})
                with self.subTest(retry=retry), mock.patch.object(exp, "api") as api, self.assertRaises(RuntimeError):
                    exp.dryrun()
                api.assert_not_called()
            exp.save("testbed.json", original)
            exp.identity["priority"] = 100
            with mock.patch.object(exp, "api") as api, self.assertRaises(RuntimeError):
                exp.dryrun()
            api.assert_not_called()

    def test_changed_secret_errors_report_paths_without_values(self):
        expected = {"testbed": {"secret": "original-private-token"}}
        with self.assertRaises(RuntimeError) as error:
            run.require_requested_fields(expected, {"testbed": {"secret": "new-private-token"}})
        self.assertIn("testbed.secret", str(error.exception))
        self.assertNotIn("private-token", str(error.exception))


if __name__ == "__main__":
    unittest.main()
