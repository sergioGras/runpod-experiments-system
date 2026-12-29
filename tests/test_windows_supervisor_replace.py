"""Exercise bounded heartbeat replacement with a real Windows sharing lock."""
import ctypes
from ctypes import wintypes
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest

from runpod_experiments.supervision import _replace_supervisor_state


@unittest.skipUnless(os.name == "nt", "Windows sharing semantics")
class WindowsReplaceTests(unittest.TestCase):
    def test_delayed_reader_releases_without_cleanup(self):
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
            wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
        kernel.CreateFileW.restype = wintypes.HANDLE
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            temporary = state.with_suffix(".tmp")
            state.write_text("old", encoding="utf-8")
            temporary.write_text("new", encoding="utf-8")
            # Permit reads and writes but omit FILE_SHARE_DELETE.
            handle = kernel.CreateFileW(str(state), 0x80000000, 3, None, 3, 0x80, None)
            if handle == wintypes.HANDLE(-1).value:
                raise ctypes.WinError(ctypes.get_last_error())
            release = threading.Timer(4.5, lambda: kernel.CloseHandle(handle))
            release.start()
            try:
                _replace_supervisor_state(temporary, state, time.sleep)
                self.assertEqual(state.read_text(encoding="utf-8"), "new")
            finally:
                release.join()


if __name__ == "__main__":
    unittest.main()
