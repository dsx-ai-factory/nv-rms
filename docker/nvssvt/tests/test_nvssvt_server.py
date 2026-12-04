# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Tests for the NVSSVT launcher API: it accepts only the fields RMS drives, and
keeps DUT credentials off the NVSSVT command line.

Run from docker/nvssvt with fastapi, httpx and pyyaml installed:
    python -m unittest discover -s tests
"""

import re
import stat
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fastapi.testclient import TestClient  # noqa: E402

import nvssvt_server  # noqa: E402

ACCEPTED_FIELDS = {
    "run_id",
    "bmc_ip",
    "bmc_user",
    "bmc_pwd",
    "host_ip",
    "host_user",
    "host_pwd",
    "quallevel",
}
# Every NVSSVT option the launcher used to accept beyond ACCEPTED_FIELDS.
REMOVED_FIELDS = {
    "mgmtsuites": ["x"],
    "servertype": "x",
    "boardtype": "x",
    "dcgmport": "x",
    "config": "/etc/passwd",
    "dutconfig": "/etc/passwd",
    "useroemconfig": "/etc/passwd",
    "config_override": "key: value\n",
    "logdir": "/etc",
    "ignorequallevelteststorun": ["x"],
    "catalogtesttoexecute": ["x"],
    "verbose": True,
    "local": True,
    "nologsanitization": True,
    "stop_on_preflight_failure": True,
    "allow_preflight_failures": True,
    "allow_security_failures": True,
    "auto_remediate": True,
    "fast_start": True,
    "clear_bmc_logs": True,
    "ignoreconfigversion": True,
}

# Shaped like the bundle's dut_config.yaml: defaults, then a DUT entry, then
# whatever else the bundle ships after it.
TEMPLATE = """\
dut_file_revision: "2.0.0"
MaximumAllowedParallelInstant: 20

DUT_Defaults: &dut_defaults ## User should not modify this line or add anything before this section
  BMC_IP: ""
  BMC_USERNAME: ""
  BMC_PASSWORD: ""
  HOST_IP: ""
  HOST_USERNAME: ""
  HOST_PASSWORD: ""
  ipmi_cipher: "-C 17"

# Create a dut object and inherit defaults.
dut-1:  #Node name. Must be unique for each node
  <<: *dut_defaults
  # BMC_IP: ""

dut-2:
  <<: *dut_defaults
"""

CREDENTIALS = {
    "bmc_ip": "10.0.0.5",
    "bmc_user": "admin",
    "bmc_pwd": "bmc-secret",
    "host_ip": "10.0.0.6",
    "host_user": "root",
    "host_pwd": "host-secret",
}


class FakeProcess:
    """A launched process that runs until finish() is called."""

    pid = 4242

    def __init__(self):
        self._exited = threading.Event()

    def poll(self):
        return 0 if self._exited.is_set() else None

    def wait(self):
        self._exited.wait()
        return 0

    def finish(self):
        self._exited.set()


class LauncherApiTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        binary = root / "nvssvt"
        binary.write_text("")
        template = root / "template_dut_config.yaml"
        template.write_text(TEMPLATE, encoding="utf-8")
        self.processes = []
        self.addCleanup(self.finish_all)
        popen = mock.patch.object(nvssvt_server.subprocess, "Popen", side_effect=self._spawn)
        for patcher in (
            mock.patch.object(nvssvt_server, "NVSSVT_BIN", str(binary)),
            mock.patch.object(nvssvt_server, "RUNS_ROOT", root / "api_runs"),
            mock.patch.object(nvssvt_server, "DUT_CONFIG_TEMPLATE", template),
            mock.patch.dict(nvssvt_server._runs, clear=True),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.popen = popen.start()
        self.addCleanup(popen.stop)
        self.client = TestClient(nvssvt_server.app)

    def finish_all(self):
        # Release the per-run watcher threads.
        for process in self.processes:
            process.finish()

    def wait_until_removed(self, path, timeout=5.0):
        deadline = time.monotonic() + timeout
        while path.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        return not path.exists()

    def _spawn(self, *args, **kwargs):
        process = FakeProcess()
        self.processes.append(process)
        return process

    def launch(self, body):
        return self.client.post("/runs", json=body)

    def spawned_argv(self, call=-1):
        return self.popen.call_args_list[call].args[0]

    def dut_config_path(self, run_id):
        return nvssvt_server.RUNS_ROOT / run_id / ".credentials" / "dut_config.yaml"

    def credentials_dir(self, run_id):
        return nvssvt_server.RUNS_ROOT / run_id / ".credentials"

    def test_the_model_declares_exactly_the_fields_rms_sends(self):
        self.assertEqual(set(nvssvt_server.LaunchRequest.model_fields), ACCEPTED_FIELDS)

    def test_every_removed_field_is_rejected_with_422_and_launches_nothing(self):
        for field, value in REMOVED_FIELDS.items():
            with self.subTest(field=field):
                response = self.launch({"quallevel": ["NICo"], field: value})

                self.assertEqual(response.status_code, 422)
        self.popen.assert_not_called()

    def test_status_reports_a_launched_run(self):
        self.launch({"run_id": "abc123"})

        self.assertEqual(self.client.get("/runs/abc123").status_code, 200)
        self.assertEqual(self.client.get("/runs/nope").status_code, 404)

    def test_launch_hands_nvssvt_the_run_dut_config_and_no_credentials(self):
        response = self.launch({"run_id": "abc123", "quallevel": ["NICo"], **CREDENTIALS})

        self.assertEqual(response.status_code, 200)
        run_dir = nvssvt_server.RUNS_ROOT / "abc123"
        self.assertEqual(
            self.spawned_argv(),
            [
                nvssvt_server.NVSSVT_BIN,
                "--dutconfig", str(run_dir / ".credentials" / "dut_config.yaml"),
                "-q", "NICo",
                "--logdir", str(run_dir),
                "--nologcompression",
            ],
        )
        for value in CREDENTIALS.values():
            self.assertFalse(any(value in arg for arg in self.spawned_argv()), value)

    def quallevel_args(self):
        argv = self.spawned_argv()
        start = argv.index("-q") + 1
        return argv[start : argv.index("--logdir")]

    def test_quallevel_defaults_to_nico_when_unspecified(self):
        self.launch({"run_id": "abc123", **CREDENTIALS})

        self.assertEqual(self.quallevel_args(), ["NICo"])

    def test_an_empty_quallevel_also_defaults_to_nico(self):
        self.launch({"run_id": "abc123", "quallevel": [], **CREDENTIALS})

        self.assertEqual(self.quallevel_args(), ["NICo"])

    def test_an_explicit_quallevel_is_kept(self):
        self.launch({"run_id": "abc123", "quallevel": ["L10", "L11"], **CREDENTIALS})

        self.assertEqual(self.quallevel_args(), ["L10", "L11"])

    def test_a_quallevel_that_the_cli_would_read_as_a_flag_is_rejected_and_launches_nothing(self):
        bad_levels = ["-x", "--auto_remediate", "-q", "", "a b", "L10;ls", "../x", "x" * 33, "-"]
        for level in bad_levels:
            with self.subTest(level=level):
                response = self.launch({"quallevel": ["NICo", level]})

                self.assertEqual(response.status_code, 422)
        self.popen.assert_not_called()

    def test_quallevel_shapes_that_are_real_levels_are_accepted(self):
        for level in ("NICo", "L10", "L11", "a.b-c_d", "x" * 32):
            with self.subTest(level=level):
                self.assertEqual(nvssvt_server.LaunchRequest(quallevel=[level]).quallevel, [level])

    def test_the_run_record_does_not_retain_the_command_line(self):
        self.launch({"run_id": "abc123", **CREDENTIALS})

        self.assertNotIn("argv", nvssvt_server._runs["abc123"])

    def test_dut_config_is_private_and_carries_the_credentials_on_the_template_defaults(self):
        self.launch({"run_id": "abc123", **CREDENTIALS})

        path = self.dut_config_path("abc123")
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(path.parent.stat().st_mode), 0o700)
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        # One DUT only: the template's other entries are not carried over.
        self.assertEqual(set(config) - {"DUT_Defaults", "dut_file_revision", "MaximumAllowedParallelInstant"}, {"dut-1"})
        dut = config["dut-1"]
        self.assertEqual(dut["BMC_IP"], "10.0.0.5")
        self.assertEqual(dut["BMC_USERNAME"], "admin")
        self.assertEqual(dut["BMC_PASSWORD"], "bmc-secret")
        self.assertEqual(dut["HOST_IP"], "10.0.0.6")
        self.assertEqual(dut["HOST_USERNAME"], "root")
        self.assertEqual(dut["HOST_PASSWORD"], "host-secret")
        self.assertEqual(dut["ipmi_cipher"], "-C 17")

    def test_a_request_without_host_details_leaves_the_host_fields_at_their_defaults(self):
        self.launch({"run_id": "abc123", "bmc_ip": "10.0.0.5", "bmc_user": "admin", "bmc_pwd": "pw"})

        dut = yaml.safe_load(self.dut_config_path("abc123").read_text(encoding="utf-8"))["dut-1"]

        self.assertEqual(dut["HOST_IP"], "")
        self.assertEqual(dut["HOST_PASSWORD"], "")

    def test_credentials_are_removed_when_the_process_exits_without_any_request(self):
        self.launch({"run_id": "abc123", **CREDENTIALS})
        self.assertTrue(self.credentials_dir("abc123").exists())

        self.processes[0].finish()

        self.assertTrue(self.wait_until_removed(self.credentials_dir("abc123")), "no request, so only the watcher can remove it")
        self.assertTrue((nvssvt_server.RUNS_ROOT / "abc123").is_dir())

    def test_credentials_are_removed_at_the_first_request_after_the_process_exits(self):
        self.launch({"run_id": "abc123", **CREDENTIALS})
        self.assertTrue(self.dut_config_path("abc123").exists(), "removed while the scan is running")
        self.client.get("/runs/abc123")
        self.assertTrue(self.dut_config_path("abc123").exists(), "removed by a status poll while running")

        self.processes[0].finish()
        response = self.client.get("/runs/abc123")

        self.assertEqual(response.status_code, 200)
        self.assertFalse(self.credentials_dir("abc123").exists(), "credentials outlived the process")
        self.assertTrue((nvssvt_server.RUNS_ROOT / "abc123").is_dir())

    def test_a_later_launch_also_removes_finished_runs_credentials(self):
        self.launch({"run_id": "first", **CREDENTIALS})
        self.processes[0].finish()

        self.launch({"run_id": "second", **CREDENTIALS})

        self.assertFalse(self.credentials_dir("first").exists())
        self.assertTrue(self.credentials_dir("second").exists(), "removed a running scan's credentials")

    def test_credentials_of_runs_this_launcher_has_no_record_of_are_removed(self):
        leftover = self.credentials_dir("from-before-restart")
        leftover.mkdir(parents=True)
        (leftover / "dut_config.yaml").write_text("BMC_PASSWORD: 'leftover'\n", encoding="utf-8")

        self.assertEqual(self.client.get("/runs/nope").status_code, 404)

        self.assertFalse(leftover.exists())

    def test_a_run_being_reserved_keeps_its_credentials(self):
        credentials = self.credentials_dir("starting")
        credentials.mkdir(parents=True)
        nvssvt_server._reserved_run_ids.add("starting")
        self.addCleanup(nvssvt_server._reserved_run_ids.discard, "starting")

        self.client.get("/runs/nope")

        self.assertTrue(credentials.exists())

    def test_cleanup_never_removes_nvssvts_own_dut_config_copy(self):
        run_dir = nvssvt_server.RUNS_ROOT / "abc123"
        results_copy = run_dir / "NVSSVT_Logs_1" / "dut_config.yaml"
        in_run_dir = run_dir / "dut_config.yaml"
        results_copy.parent.mkdir(parents=True)
        results_copy.write_text("BMC_PASSWORD: XXXX\n", encoding="utf-8")
        in_run_dir.write_text("BMC_PASSWORD: XXXX\n", encoding="utf-8")
        self.credentials_dir("abc123").mkdir()

        self.client.get("/runs/nope")

        self.assertFalse(self.credentials_dir("abc123").exists())
        self.assertTrue(results_copy.exists())
        self.assertTrue(in_run_dir.exists())

    def test_parallel_runs_get_separate_dut_configs(self):
        self.launch({"run_id": "run-a", "bmc_ip": "10.0.0.1", "bmc_user": "a", "bmc_pwd": "pw-a"})
        self.launch({"run_id": "run-b", "bmc_ip": "10.0.0.2", "bmc_user": "b", "bmc_pwd": "pw-b"})

        a = yaml.safe_load(self.dut_config_path("run-a").read_text(encoding="utf-8"))["dut-1"]
        b = yaml.safe_load(self.dut_config_path("run-b").read_text(encoding="utf-8"))["dut-1"]
        self.assertEqual((a["BMC_IP"], a["BMC_PASSWORD"]), ("10.0.0.1", "pw-a"))
        self.assertEqual((b["BMC_IP"], b["BMC_PASSWORD"]), ("10.0.0.2", "pw-b"))
        self.processes[0].finish()
        self.client.get("/runs/run-a")
        self.assertFalse(self.credentials_dir("run-a").exists())
        self.assertTrue(self.dut_config_path("run-b").exists(), "one run's exit removed another's config")

    def test_a_failed_spawn_leaves_nothing_behind(self):
        self.popen.side_effect = OSError("exec failed")

        with self.assertRaises(OSError):
            self.launch({"run_id": "abc123", **CREDENTIALS})

        self.assertFalse((nvssvt_server.RUNS_ROOT / "abc123").exists())

    def test_values_are_written_verbatim(self):
        passwords = ["plain", "with space", "has#hash", "a: b", "it's", 'say "hi"', "back\\slash", "ünï-çödé", "-lead", "trail-"]
        for index, password in enumerate(passwords):
            with self.subTest(password=password):
                run_id = f"verbatim-{index}"
                response = self.launch({"run_id": run_id, "bmc_ip": "10.0.0.5", "bmc_user": "admin", "bmc_pwd": password})

                self.assertEqual(response.status_code, 200)
                text = self.dut_config_path(run_id).read_text(encoding="utf-8")
                self.assertEqual(yaml.safe_load(text)["dut-1"]["BMC_PASSWORD"], password)
                # The exact string, not adjacent to a word character or hyphen.
                self.assertTrue(re.search(r"(?<![\w-])" + re.escape(password) + r"(?![\w-])", text, flags=re.M))

    def test_values_that_cannot_be_written_verbatim_are_refused_before_anything_is_created(self):
        for password in ("new\nline", "tab\tchar", "it's \"both\"", "it's back\\slash"):
            with self.subTest(password=password):
                response = self.launch({"run_id": "refused", "bmc_ip": "10.0.0.5", "bmc_pwd": password})

                self.assertEqual(response.status_code, 400)
                self.assertNotIn(password, response.text)
                self.assertFalse((nvssvt_server.RUNS_ROOT / "refused").exists())
        self.popen.assert_not_called()

    def test_a_missing_template_is_a_server_error_that_launches_nothing(self):
        with mock.patch.object(nvssvt_server, "DUT_CONFIG_TEMPLATE", Path(self.tmp.name) / "absent.yaml"):
            response = self.launch({"run_id": "abc123", **CREDENTIALS})

        self.assertEqual(response.status_code, 500)
        self.popen.assert_not_called()


class YamlScalarTest(unittest.TestCase):
    def test_plain_values_are_single_quoted(self):
        self.assertEqual(nvssvt_server._yaml_scalar("F", "pw"), "'pw'")
        self.assertEqual(nvssvt_server._yaml_scalar("F", "a: b #c"), "'a: b #c'")

    def test_a_value_with_an_apostrophe_is_double_quoted(self):
        self.assertEqual(nvssvt_server._yaml_scalar("F", "it's"), '"it\'s"')

    def test_a_value_with_both_quotes_or_an_apostrophe_and_backslash_is_refused(self):
        for value in ("it's \"both\"", "it's back\\slash"):
            with self.subTest(value=value):
                with self.assertRaises(nvssvt_server.HTTPException) as caught:
                    nvssvt_server._yaml_scalar("BMC_PASSWORD", value)
                self.assertEqual(caught.exception.status_code, 400)
                self.assertIn("BMC_PASSWORD", caught.exception.detail)
                self.assertNotIn(value, caught.exception.detail)

    def test_control_characters_are_refused(self):
        for value in ("a\nb", "a\rb", "a\tb", "a\x00b", "a\x7fb"):
            with self.subTest(value=value):
                with self.assertRaises(nvssvt_server.HTTPException):
                    nvssvt_server._yaml_scalar("F", value)

    def test_c1_controls_and_unicode_line_breaks_are_refused(self):
        for value in ("a\x85b", "a\x80b", "a\x9fb", "a\u2028b", "a\u2029b"):
            with self.subTest(value=value):
                with self.assertRaises(nvssvt_server.HTTPException) as caught:
                    nvssvt_server._yaml_scalar("BMC_PASSWORD", value)
                self.assertEqual(caught.exception.status_code, 400)
                self.assertNotIn(value, caught.exception.detail)

    def test_accepted_values_survive_a_yaml_round_trip_verbatim(self):
        """Accepted values load back unchanged."""
        for value in ("pw", "it's", 'say "hi"', "a: b #c", "back\\slash", "pä\u00a0ss", "\u2764"):
            with self.subTest(value=value):
                scalar = nvssvt_server._yaml_scalar("F", value)
                self.assertEqual(yaml.safe_load(f"k: {scalar}\n")["k"], value)

    def test_the_empty_string_is_written_as_an_empty_scalar(self):
        self.assertEqual(nvssvt_server._yaml_scalar("F", ""), "''")


class RenderDutConfigTest(unittest.TestCase):
    def render(self, template, **fields):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "dut_config.yaml"
            path.write_text(template, encoding="utf-8")
            with mock.patch.object(nvssvt_server, "DUT_CONFIG_TEMPLATE", path):
                return nvssvt_server._render_dut_config(nvssvt_server.LaunchRequest(**fields))

    def test_keeps_everything_before_the_first_entry_and_drops_later_entries(self):
        text = self.render(TEMPLATE, bmc_ip="10.0.0.5")

        self.assertTrue(text.startswith(TEMPLATE.split("dut-1:")[0]))
        self.assertTrue(text.endswith("\n"))
        config = yaml.safe_load(text)
        self.assertIn("dut-1", config)
        self.assertNotIn("dut-2", config)

    def test_only_fields_that_were_sent_are_overridden(self):
        config = yaml.safe_load(self.render(TEMPLATE, bmc_ip="10.0.0.5"))

        self.assertEqual(config["dut-1"]["BMC_IP"], "10.0.0.5")
        self.assertEqual(config["dut-1"]["HOST_IP"], "")

    def test_merges_the_anchor_the_template_defines_whatever_its_name(self):
        template = TEMPLATE.replace("&dut_defaults", "&base_defaults").replace("*dut_defaults", "*base_defaults")

        config = yaml.safe_load(self.render(template, bmc_ip="10.0.0.5"))

        self.assertEqual(config["dut-1"]["ipmi_cipher"], "-C 17")

    def test_a_template_without_the_defaults_anchor_is_a_500(self):
        for template in (
            TEMPLATE.replace("DUT_Defaults: &dut_defaults", "DUT_Defaults:"),
            TEMPLATE.replace("DUT_Defaults", "Other_Defaults"),
            "",
        ):
            with self.subTest(template=template[:60]):
                with self.assertRaises(nvssvt_server.HTTPException) as caught:
                    self.render(template)
                self.assertEqual(caught.exception.status_code, 500)

    def test_a_template_with_no_entry_after_the_defaults_is_a_500(self):
        defaults_only = TEMPLATE.split("# Create a dut object")[0]

        with self.assertRaises(nvssvt_server.HTTPException) as caught:
            self.render(defaults_only)
        self.assertEqual(caught.exception.status_code, 500)


class WriteDutConfigTest(unittest.TestCase):
    def test_creates_a_private_file_in_a_private_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = nvssvt_server._write_dut_config(Path(tmp), "BMC_PASSWORD: 'x'\n")

            self.assertEqual(path, Path(tmp) / ".credentials" / "dut_config.yaml")
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(stat.S_IMODE(path.parent.stat().st_mode), 0o700)
            self.assertEqual(path.read_text(encoding="utf-8"), "BMC_PASSWORD: 'x'\n")

    def test_never_overwrites_an_existing_credentials_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            nvssvt_server._write_dut_config(Path(tmp), "first\n")

            with self.assertRaises(FileExistsError):
                nvssvt_server._write_dut_config(Path(tmp), "second\n")


if __name__ == "__main__":
    unittest.main()
