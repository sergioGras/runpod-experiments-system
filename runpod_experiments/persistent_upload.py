"""One bounded direct SSH process per bundle with acknowledged progress."""
from collections import deque
import json
from pathlib import Path
import shlex
import struct
import subprocess
import threading
import time

# Only the existing reviewed command generator supplies commands. A separate
# stdin per command prevents a short write consuming the next frame.
RECEIVER = """
import struct, subprocess, sys
stream = sys.stdin.buffer
while True:
    header = stream.read(8)
    if not header:
        break
    n, size = struct.unpack("!II", header)
    if n > 65536 or size > 1000000:
        sys.exit(1)
    command = stream.read(n)
    data = stream.read(size)
    if len(command) != n or len(data) != size:
        sys.exit(1)
    result = subprocess.run(["sh", "-c", command.decode("utf8")], input=data,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=89)
    if len(result.stdout) > 65536:
        sys.exit(1)
    sys.stdout.buffer.write(struct.pack("!II", result.returncode, len(result.stdout)) + result.stdout)
    sys.stdout.buffer.flush()
"""


class DirectSession:
    def __init__(self):
        self.process = None

    def close(self):
        if self.process is not None:
            process, self.process = self.process, None
            process.kill()
            process.wait(timeout=5)
            process.stdin.close()
            process.stdout.close()

    def __call__(self, argv, *, input, timeout, **kwargs):
        if self.process is not None and self.process.poll() is not None:
            self.close()
        if self.process is None:
            self.process = subprocess.Popen(
                [*argv[:-1], "python3 -u -c " + shlex.quote(RECEIVER)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        process = self.process
        command = argv[-1].encode("utf8")
        expired = threading.Event()

        def expire():
            expired.set()
            process.kill()

        timer = threading.Timer(timeout, expire)
        timer.start()
        try:
            process.stdin.write(struct.pack("!II", len(command), len(input)) + command + input)
            process.stdin.flush()
            header = process.stdout.read(8)
            if len(header) != 8:
                raise OSError("Missing upload response")
            status, length = struct.unpack("!II", header)
            if length > 65536:
                raise OSError("Oversized upload response")
            output = process.stdout.read(length)
            if len(output) != length or expired.is_set():
                raise OSError("Incomplete upload response")
            return subprocess.CompletedProcess([], status, output, b"")
        except OSError:
            self.close()
            raise
        finally:
            timer.cancel()
            timer.join()


class UploadProgress:
    def __init__(self, total, start, deadline, path):
        self.total = total
        self.start = start
        self.deadline = deadline
        self.path = Path(path)
        self.samples = deque([(start, 0)])
        self.last_log = self.last_check = start
        self.verified = self.partial = self.retries = self.misses = 0

    def check(self, final=False):
        now = time.monotonic()
        if not final and now - self.last_log < 60:
            return
        done = self.verified + self.partial
        while len(self.samples) > 1 and self.samples[1][0] <= now - 300:
            self.samples.popleft()
        then, previous = self.samples[0]
        self.samples.append((now, done))
        self.last_log = now
        remaining = self.total - done
        overall = done / max(now - self.start, 1)
        recent = (done - previous) / max(now - then, 1)
        required = remaining / max(self.deadline - now, 0.001)
        if now - self.start >= 600 and now - self.last_check >= 300:
            self.last_check = now
            self.misses = self.misses + 1 if max(overall, recent) < required else 0
        with self.path.open("a", encoding="utf8") as log:
            log.write(json.dumps(dict(elapsed_s=now-self.start, verified_bytes=self.verified,
                partial_bytes=self.partial, retries=self.retries, total_bytes=self.total,
                overall_bps=overall, recent_bps=recent, required_bps=required,
                consecutive_misses=self.misses)) + "\n")
        if self.misses >= 2 and remaining:
            raise TimeoutError("Both upload forecasts exceed the transfer deadline")
