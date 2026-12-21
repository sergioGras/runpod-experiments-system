import base64
import hashlib
import io
from pathlib import Path
import shlex
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from runpod_experiments.gpu_probe import (
    GPUProbeTransportError, _run_bounded, pin_first_gpu_host_key, probe_gpu_runtime,
)
from runpod_experiments.provider import SSHRouteEndpoint
from runpod_experiments.supervisor_process import _gpu_host_key_pinner


FRAME = (
    b"__RPE_DRIVER_BEGIN__\n"
    b"| NVIDIA-SMI 570.172.08 Driver Version: 570.172.08 CUDA Version: 12.8     |\n"
    b"__RPE_GPU_BEGIN__\n"
    b"GPU-a1,NVIDIA A40,46068\n"
)


class GPUProbeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="gpu-probe-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.key = self.root / "id_ed25519"
        self.key.write_bytes(b"synthetic-private-key")
        self.known_hosts = self.root / "known_hosts"
        self.known_hosts.write_bytes(b"[gpu.example]:22 ssh-ed25519 AAAA\n")
        self.endpoint = SSHRouteEndpoint("gpu.example", 22, "root", "direct")

    def test_first_key_scan_checks_host_and_never_overwrites_a_pin(self):
        self.known_hosts.write_bytes(b"")
        kind = b"ssh-ed25519"
        blob = len(kind).to_bytes(4, "big") + kind + (32).to_bytes(4, "big") + bytes(range(32))
        line = b"gpu.example ssh-ed25519 " + base64.b64encode(blob) + b"\n"
        with patch("runpod_experiments.gpu_probe.shutil.which", return_value="ssh-keyscan"):
            with self.assertRaisesRegex(GPUProbeTransportError, "gpu_host_key_scan_invalid"):
                pin_first_gpu_host_key(self.endpoint, self.known_hosts, timeout_seconds=2,
                                       runner=lambda *_a, **_kw: line.replace(b"gpu", b"wrong"))
            self.assertEqual(self.known_hosts.read_bytes(), b"")
            digest = pin_first_gpu_host_key(self.endpoint, self.known_hosts, timeout_seconds=2,
                                            runner=lambda *_a, **_kw: line)
            self.assertEqual(digest, hashlib.sha256(line).hexdigest())
            with self.assertRaisesRegex(GPUProbeTransportError, "gpu_host_key_policy_invalid"):
                pin_first_gpu_host_key(self.endpoint, self.known_hosts, timeout_seconds=2,
                                       runner=lambda *_a, **_kw: self.fail("must not scan again"))

    def test_first_key_scan_keeps_timeout_nonzero_exit_and_empty_result_distinct(self):
        self.known_hosts.write_bytes(b"")
        with patch("runpod_experiments.gpu_probe.shutil.which", return_value="ssh-keyscan"):
            for runner_error, expected in (
                    ("gpu_probe_timeout", "gpu_host_key_scan_timeout"),
                    ("gpu_probe_remote_failed", "gpu_host_key_scan_nonzero_exit")):
                def failed_runner(*_args, _code=runner_error, **_kwargs):
                    raise GPUProbeTransportError(_code)

                with self.subTest(expected=expected):
                    with self.assertRaisesRegex(GPUProbeTransportError, expected):
                        pin_first_gpu_host_key(
                            self.endpoint, self.known_hosts, timeout_seconds=2,
                            runner=failed_runner)
                    self.assertEqual(self.known_hosts.read_bytes(), b"")

            with self.assertRaisesRegex(GPUProbeTransportError, "gpu_host_key_not_ready"):
                pin_first_gpu_host_key(
                    self.endpoint, self.known_hosts, timeout_seconds=2,
                    runner=lambda *_a, **_kw: b"")
            self.assertEqual(self.known_hosts.read_bytes(), b"")

    def test_host_key_scan_leaves_time_for_the_scanner_to_report_failure(self):
        self.known_hosts.write_bytes(b"")
        for hard_limit, scanner_limit in ((8, 7), (4, 3), (1, 1)):
            def unavailable(argv, *, timeout_seconds, max_output_bytes):
                self.assertEqual(argv[1:3], ["-T", str(scanner_limit)])
                self.assertEqual(timeout_seconds, hard_limit)
                self.assertEqual(max_output_bytes, 4096)
                raise GPUProbeTransportError("gpu_probe_remote_failed")

            with self.subTest(hard_limit=hard_limit), patch(
                    "runpod_experiments.gpu_probe.shutil.which", return_value="ssh-keyscan"):
                with self.assertRaisesRegex(GPUProbeTransportError, "gpu_host_key_scan_nonzero_exit"):
                    pin_first_gpu_host_key(self.endpoint, self.known_hosts,
                                           timeout_seconds=hard_limit, runner=unavailable)
                self.assertEqual(self.known_hosts.read_bytes(), b"")

    def test_explicit_quiet_scanner_uses_the_bound_binary_without_path_lookup(self):
        self.known_hosts.write_bytes(b"")
        scanner = self.root / "ssh-keyscan.exe"
        scanner.write_bytes(b"synthetic executable placeholder")
        kind = b"ssh-ed25519"
        blob = len(kind).to_bytes(4, "big") + kind + (32).to_bytes(4, "big") + bytes(range(32))
        line = b"gpu.example ssh-ed25519 " + base64.b64encode(blob) + b"\n"
        captured = {}

        def runner(argv, **kwargs):
            captured.update(argv=argv, kwargs=kwargs)
            return line

        pinner = _gpu_host_key_pinner(scanner, quiet=True)
        with patch("runpod_experiments.gpu_probe.shutil.which",
                   side_effect=AssertionError("explicit scanner must not use PATH")):
            digest = pinner(self.endpoint, self.known_hosts,
                            timeout_seconds=2, runner=runner)
        self.assertEqual(digest, hashlib.sha256(line).hexdigest())
        self.assertEqual(captured["argv"], [str(scanner), "-q", "-T", "1", "-p", "22",
                                             "-t", "ed25519", "gpu.example"])
        self.assertEqual(captured["kwargs"], {"timeout_seconds": 2, "max_output_bytes": 4096})
        self.assertEqual(self.known_hosts.read_bytes(), line)

    def test_probe_uses_fixed_read_only_command_and_strict_direct_host_key(self):
        captured = {}

        def runner(argv, **kwargs):
            captured.update(argv=argv, kwargs=kwargs)
            return FRAME

        observed, policy_sha256 = probe_gpu_runtime(
            self.endpoint, self.key, self.known_hosts,
            observed_epoch=1_900_000_000, runner=runner)
        self.assertEqual(observed.devices[0].uuid, "GPU-a1")
        self.assertEqual(policy_sha256, hashlib.sha256(self.known_hosts.read_bytes()).hexdigest())
        argv = captured["argv"]
        self.assertEqual(argv[1:3], ["-F", "none"])
        self.assertIn("StrictHostKeyChecking=yes", argv)
        self.assertIn("UserKnownHostsFile=" + str(self.known_hosts), argv)
        self.assertIn("ProxyCommand=none", argv)
        self.assertIn("ForwardAgent=no", argv)
        self.assertIn("nvidia-smi --query-gpu=uuid,name,memory.total", argv[-1])
        remote = shlex.split(argv[-1])[-1]
        self.assertIn("nvidia-smi | grep -m1 'NVIDIA-SMI'", remote)
        self.assertNotIn("nvidia-smi | head -n 1", remote)
        self.assertNotIn("nvidia-smi -q", argv[-1])
        self.assertEqual(captured["kwargs"]["timeout_seconds"], 20)
        self.assertEqual(captured["kwargs"]["max_output_bytes"], 32_768)

    def test_rejects_non_direct_route_and_malformed_probe_frame(self):
        proxy = SSHRouteEndpoint("gpu.example", 443, "root", "proxy")
        with self.assertRaisesRegex(GPUProbeTransportError, "direct_route_required"):
            probe_gpu_runtime(proxy, self.key, self.known_hosts,
                              observed_epoch=1_900_000_000)
        with self.assertRaisesRegex(ValueError, "probe_frame_malformed"):
            probe_gpu_runtime(
                self.endpoint, self.key, self.known_hosts,
                observed_epoch=1_900_000_000, runner=lambda *_a, **_k: b"unexpected")

    def test_rejects_changed_known_hosts_policy_during_probe(self):
        def runner(_argv, **_kwargs):
            self.known_hosts.write_bytes(b"changed host key policy\n")
            return FRAME

        with self.assertRaisesRegex(GPUProbeTransportError, "known_hosts_changed"):
            probe_gpu_runtime(self.endpoint, self.key, self.known_hosts,
                              observed_epoch=1_900_000_000, runner=runner)

    def test_local_output_reader_enforces_byte_limit(self):
        class Process:
            def __init__(self, output):
                self.stdout = io.BytesIO(output)
                self.killed = False

            def wait(self, timeout=None):
                return 0

            def kill(self):
                self.killed = True

        valid = Process(b"12345")
        self.assertEqual(_run_bounded(["ssh"], timeout_seconds=2,
                                      max_output_bytes=5, popen=lambda *_a, **_k: valid),
                         b"12345")
        oversized = Process(b"123456")
        with self.assertRaisesRegex(GPUProbeTransportError, "output_exceeded"):
            _run_bounded(["ssh"], timeout_seconds=2, max_output_bytes=5,
                         popen=lambda *_a, **_k: oversized)
        self.assertTrue(oversized.killed)

    def test_local_timeout_terminates_the_ssh_process(self):
        class Process:
            stdout = io.BytesIO(b"")
            killed = False
            waits = 0

            def wait(self, timeout=None):
                self.waits += 1
                if self.waits == 1:
                    raise subprocess.TimeoutExpired("ssh", timeout)
                return -9

            def kill(self):
                self.killed = True

        process = Process()
        with self.assertRaisesRegex(GPUProbeTransportError, "timeout"):
            _run_bounded(["ssh"], timeout_seconds=2,
                         popen=lambda *_a, **_k: process)
        self.assertTrue(process.killed)


if __name__ == "__main__":
    unittest.main()
