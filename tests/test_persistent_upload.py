"""Synthetic local receiver and deterministic rate traces."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from runpod_experiments.persistent_upload import DirectSession, UploadProgress
from runpod_experiments.transfer import validate_upload_timeout_seconds


class PersistentTests(unittest.TestCase):
    def test_deadline_is_opt_in(self):
        with self.assertRaises(ValueError):
            validate_upload_timeout_seconds(10800)
        self.assertEqual(validate_upload_timeout_seconds(10800, persistent=True), 10800)
        with self.assertRaises(ValueError):
            validate_upload_timeout_seconds(10801, persistent=True)

    def test_local_receiver_reuses_process_and_preserves_binary_frames(self):
        import subprocess
        from runpod_experiments.persistent_upload import RECEIVER
        import shutil
        shell = shutil.which("sh") or "C:/Program Files/Git/usr/bin/sh.exe"
        if not Path(shell).is_file():
            self.skipTest("local shell required")
        receiver = RECEIVER.replace('"sh",', repr(shell) + ',')
        spawn = subprocess.Popen
        session = DirectSession()
        command = '"' + Path(shell).with_name("cat.exe").as_posix() + '"' if sys.platform == "win32" else "cat"
        data = bytes(range(256)) * 128
        try:
            with patch("subprocess.Popen", side_effect=lambda *a, **kw:
                       spawn([sys.executable, "-u", "-c", receiver], **kw)) as start:
                for blob in (data, b"", b"last"):
                    result = session(["ssh", command], input=blob, timeout=30)
                    self.assertEqual(result.returncode, 0)
                    self.assertEqual(result.stdout, blob)
                self.assertEqual(start.call_count, 1)
        finally:
            session.close()

    def test_forecast_requires_two_misses_and_recovers_after_burst(self):
        with tempfile.TemporaryDirectory() as folder:
            log = Path(folder) / "progress.jsonl"
            monitor = UploadProgress(10000, 0, 1000, log)
            with patch("time.monotonic", side_effect=[600, 660, 900, 960]):
                monitor.partial = 100
                monitor.check()
                monitor.check()
                self.assertEqual(monitor.misses, 1)
                monitor.partial = 9900
                monitor.check()
                self.assertEqual(monitor.misses, 0)
                monitor.verified, monitor.partial = 10000, 0
                monitor.check(final=True)
            self.assertEqual(json.loads(log.read_text().splitlines()[-1])["verified_bytes"], 10000)

    def test_sustained_slow_transfer_stops(self):
        with tempfile.TemporaryDirectory() as folder:
            monitor = UploadProgress(10000, 0, 1800, Path(folder) / "progress.jsonl")
            with patch("time.monotonic", side_effect=[540, 600, 900]):
                monitor.check()
                monitor.check()
                with self.assertRaises(TimeoutError):
                    monitor.check()
