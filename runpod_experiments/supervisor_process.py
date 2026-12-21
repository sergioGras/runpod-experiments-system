"""Launch the supervisor as a separate local process; never creates a Pod."""
import argparse
import json
import os
import subprocess
import sys
import ctypes
import threading
from functools import partial
from pathlib import Path

from runpod_experiments.attempts import AttemptLedger
from runpod_experiments.contracts import ResourceKind
from runpod_experiments.execution_store import ExecutionStore
from runpod_experiments.host_identity import (
    current_boot_identity, supervisor_process_lock,
)
from runpod_experiments.runpod import RunPodClient
from runpod_experiments.provider_factory import provider_client_for_attempt
from runpod_experiments.resource_policy import ResourcePolicy
from runpod_experiments.state_config import StateStoreConfig
from runpod_experiments.supervision import (
    CleanupMonitor, StoreCleanupMonitor, run_supervisor,
)
from runpod_experiments.gpu_probe import pin_first_gpu_host_key


def _launch(argv, directory, *, popen, stop_on_controller_exit=False):
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    flags = (subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW) if os.name == "nt" else 0
    with (directory / "supervisor-process.log").open("a", encoding="utf-8") as log:
        return popen(argv, stdin=subprocess.PIPE if stop_on_controller_exit else subprocess.DEVNULL,
                     stdout=log, stderr=log,
                     creationflags=flags, start_new_session=os.name != "nt", close_fds=True)


def _bootstrap_argv(arguments, provider_factory_module_roots=()):
    package_parent = str(Path(__file__).resolve().parent.parent)
    # On Windows, a venv's python.exe may be a launcher whose PID differs from
    # the actual detached interpreter that writes supervisor.json. Launch the
    # base interpreter directly so Popen.pid remains the identity checked by
    # the create controller. The supervisor imports only stdlib plus this
    # explicitly added shared package path.
    interpreter = Path(getattr(sys, "_base_executable", sys.executable))
    if not interpreter.is_file():
        interpreter = Path(sys.executable)
    bootstrap = ("import json,sys; roots=json.loads(sys.argv.pop(1)); "
                 "package=sys.argv.pop(1); sys.path[:0]=[package]+roots; "
                 "from runpod_experiments.supervisor_process import main; main()")
    return [str(interpreter), "-c", bootstrap,
            json.dumps(list(provider_factory_module_roots)), package_parent, *arguments]


def _gpu_host_key_pinner(scanner_executable=None, quiet=False):
    if type(quiet) is not bool or (quiet and scanner_executable is None):
        raise ValueError("Invalid GPU host-key scanner configuration")
    if scanner_executable is None:
        return pin_first_gpu_host_key
    return partial(pin_first_gpu_host_key,
                   scanner_executable=scanner_executable, quiet=quiet)


def launch(ledger_path, attempt_id, project_id, directory, deadline_epoch, policy_path, *, popen=subprocess.Popen):
    """Launch the legacy ledger supervisor without changing its process contract."""
    directory = Path(directory).resolve()
    arguments = ["--ledger", str(Path(ledger_path).resolve()),
        "--attempt", attempt_id, "--project", project_id, "--directory", str(directory),
        "--deadline", str(deadline_epoch), "--policy", str(Path(policy_path).resolve())]
    return _launch(_bootstrap_argv(arguments), directory, popen=popen)


def launch_execution_store(state_config, attempt_id, project_id, directory, *,
                           gpu_ssh_key_file=None, gpu_known_hosts=None,
                           stop_on_controller_exit=False,
                           gpu_host_key_tofu=False, reserve_cleanup_window=False,
                           gpu_host_key_scan_executable=None,
                           gpu_host_key_scan_quiet=False,
                           popen=subprocess.Popen):
    """Launch a store supervisor, optionally stopping when its stdin writer closes."""
    if (gpu_ssh_key_file is None) != (gpu_known_hosts is None):
        raise ValueError("GPU probe key and known-hosts paths must be supplied together")
    if type(stop_on_controller_exit) is not bool:
        raise TypeError("stop_on_controller_exit must be a bool")
    if type(gpu_host_key_tofu) is not bool or (gpu_host_key_tofu and gpu_ssh_key_file is None):
        raise ValueError("GPU host-key bootstrap requires GPU probe paths")
    if type(reserve_cleanup_window) is not bool:
        raise ValueError("Invalid cleanup window policy")
    if type(gpu_host_key_scan_quiet) is not bool:
        raise ValueError("Invalid GPU host-key scanner quiet option")
    if gpu_host_key_scan_executable is None:
        if gpu_host_key_scan_quiet:
            raise ValueError("Quiet GPU host-key scan requires an explicit scanner")
    else:
        scanner = Path(gpu_host_key_scan_executable)
        if (not gpu_host_key_tofu or gpu_ssh_key_file is None or
                not scanner.is_absolute() or scanner.is_symlink() or
                not scanner.is_file() or scanner.resolve(strict=True) != scanner.absolute()):
            raise ValueError("Invalid explicit GPU host-key scanner")
    if not isinstance(state_config, StateStoreConfig):
        raise TypeError("state_config must be a StateStoreConfig")
    path = state_config.database_path(project_id)
    if not path.is_file():
        raise FileNotFoundError("Configured execution store does not exist")
    store = ExecutionStore(str(path), project_id=project_id,
                           controller_host=state_config.controller_host)
    store.verify_attempt_lifecycle_projection(attempt_id)
    policy = store.project_policy_for_attempt(attempt_id)
    profile, _region = store.selected_resource_for_attempt(attempt_id)
    if gpu_ssh_key_file is not None and profile.kind is not ResourceKind.GPU:
        raise ValueError("GPU probe credentials require a GPU attempt")
    attempt = store.get_attempt(attempt_id)
    if attempt["state"] in ("cancelled", "terminated"):
        raise ValueError("Cannot launch supervision for a terminal attempt")
    directory = Path(directory).absolute()
    if gpu_ssh_key_file is not None:
        expected_directory = (state_config.state_root / project_id / attempt_id / "supervisor")
        if (any(path.is_symlink() for path in (
                state_config.state_root, expected_directory.parent.parent,
                expected_directory.parent, expected_directory)) or
                directory != expected_directory.absolute()):
            raise ValueError("GPU supervisor directory does not match the attempt state path")
    directory = directory.resolve()
    arguments = ["--store-root", str(state_config.state_root),
        "--controller-host", state_config.controller_host, "--attempt", attempt_id,
        "--project", project_id, "--directory", str(directory),
        "--deadline", str(attempt["deadline_epoch"])]
    if gpu_ssh_key_file is not None:
        arguments.extend(["--gpu-ssh-key-file", os.path.abspath(os.fspath(gpu_ssh_key_file)),
                          "--gpu-known-hosts", os.path.abspath(os.fspath(gpu_known_hosts))])
    if stop_on_controller_exit:
        arguments.append("--stop-on-controller-exit")
    if gpu_host_key_tofu:
        arguments.append("--gpu-host-key-tofu")
    if gpu_host_key_scan_executable is not None:
        arguments.extend(["--gpu-host-key-scan-executable",
                          os.path.abspath(os.fspath(gpu_host_key_scan_executable))])
        if gpu_host_key_scan_quiet:
            arguments.append("--gpu-host-key-scan-quiet")
    if reserve_cleanup_window:
        arguments.append("--reserve-cleanup-window")
    return _launch(_bootstrap_argv(
        arguments, policy.provider_factory_module_roots), directory, popen=popen,
        stop_on_controller_exit=stop_on_controller_exit)


def _watch_controller_pipe(stream):
    """Return a predicate set by EOF (or unexpected input) on the controller pipe."""
    stopped = threading.Event()

    def wait_for_controller():
        try:
            stream.read(1)
        except OSError:
            pass
        finally:
            stopped.set()

    threading.Thread(target=wait_for_controller, daemon=True).start()
    return stopped.is_set


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger")
    parser.add_argument("--store-root")
    parser.add_argument("--attempt", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--directory", required=True)
    parser.add_argument("--deadline", type=float, required=True)
    parser.add_argument("--policy")
    parser.add_argument("--controller-host")
    parser.add_argument("--gpu-ssh-key-file")
    parser.add_argument("--gpu-known-hosts")
    parser.add_argument("--stop-on-controller-exit", action="store_true")
    parser.add_argument("--gpu-host-key-tofu", action="store_true")
    parser.add_argument("--gpu-host-key-scan-executable")
    parser.add_argument("--gpu-host-key-scan-quiet", action="store_true")
    parser.add_argument("--reserve-cleanup-window", action="store_true")
    args = parser.parse_args()
    if (args.gpu_ssh_key_file is None) != (args.gpu_known_hosts is None):
        parser.error("GPU probe requires both --gpu-ssh-key-file and --gpu-known-hosts")
    if args.gpu_host_key_tofu and args.gpu_ssh_key_file is None:
        parser.error("GPU host-key bootstrap requires GPU probe paths")
    if args.gpu_host_key_scan_executable is None and args.gpu_host_key_scan_quiet:
        parser.error("Quiet GPU host-key scan requires an explicit scanner")
    if (args.ledger is None) == (args.store_root is None):
        parser.error("select exactly one of --ledger or --store-root")
    work_deadline_epoch = None
    if args.ledger is not None:
        if args.stop_on_controller_exit:
            parser.error("controller pipe supervision requires --store-root")
        if args.reserve_cleanup_window:
            parser.error("Reserved cleanup window requires --store-root mode")
        if args.gpu_ssh_key_file is not None:
            parser.error("GPU probe credentials are only valid in --store-root mode")
        if args.policy is None or args.controller_host is not None:
            parser.error("legacy --ledger mode requires --policy and does not accept --controller-host")
        ledger = AttemptLedger(args.ledger)
        attempt = ledger.get(args.attempt)
        if attempt["project_id"] != args.project:
            raise ValueError("Supervisor project does not match attempt")
        monitor_factory = lambda client: CleanupMonitor(
            client, ledger, args.attempt, args.project, ResourcePolicy.read(args.policy))
    else:
        if args.controller_host is None or args.policy is not None:
            parser.error("--store-root mode requires --controller-host and does not accept --policy")
        state_config = StateStoreConfig(Path(args.store_root), args.controller_host)
        store_path = state_config.database_path(args.project)
        if not store_path.is_file():
            raise FileNotFoundError("Configured execution store does not exist")
        store = ExecutionStore(str(store_path), project_id=args.project,
                               controller_host=state_config.controller_host)
        store.verify_attempt_lifecycle_projection(args.attempt)
        store.project_policy_for_attempt(args.attempt)
        profile, _region = store.selected_resource_for_attempt(args.attempt)
        attempt = store.get_attempt(args.attempt)
        if args.reserve_cleanup_window:
            work_deadline_epoch = min(
                attempt["deadline_epoch"],
                attempt["created_epoch"] + store.attempt_runtime_seconds(args.attempt))
        if attempt["deadline_epoch"] != args.deadline:
            raise ValueError("Supervisor deadline does not match stored attempt")
        if args.gpu_ssh_key_file is not None and profile.kind is not ResourceKind.GPU:
            parser.error("GPU probe credentials require a GPU attempt")
        if args.gpu_ssh_key_file is not None:
            expected_directory = (state_config.state_root / args.project /
                                  args.attempt / "supervisor").resolve(strict=False)
            if Path(args.directory).resolve(strict=False) != expected_directory:
                raise ValueError("GPU supervisor directory does not match the attempt state path")
        monitor_factory = lambda client: StoreCleanupMonitor(
            client, store, args.attempt, args.project,
            gpu_ssh_key_file=args.gpu_ssh_key_file,
            gpu_known_hosts=args.gpu_known_hosts,
            gpu_host_key_tofu=args.gpu_host_key_tofu,
            gpu_host_key_pinner=_gpu_host_key_pinner(
                args.gpu_host_key_scan_executable, args.gpu_host_key_scan_quiet),
            supervisor_directory=args.directory)
    if current_boot_identity() is None:
        raise RuntimeError("host_boot_identity_unavailable")
    if os.name == "nt":
        # Prevent automatic idle sleep while the independently supervised Pod exists.
        if not ctypes.windll.kernel32.SetThreadExecutionState(0x80000001):
            raise RuntimeError("Could not prevent automatic idle sleep")
    try:
        with supervisor_process_lock(args.directory):
            supervisor_directory = Path(args.directory)
            state_path = supervisor_directory / "supervisor.json"
            create_claimed = (attempt.get("create_claimed") is True or
                              type(attempt.get("create_claimed")) is int and
                              attempt.get("create_claimed") == 1)
            if create_claimed and (not state_path.is_file() or state_path.is_symlink()):
                stop_path = supervisor_directory / "stop.request"
                if not stop_path.is_symlink():
                    stop_path.touch(exist_ok=True)
            client = (RunPodClient.from_config() if args.store_root is None else
                      provider_client_for_attempt(store, args.attempt, "supervisor"))
            monitor = monitor_factory(client)
            if args.stop_on_controller_exit:
                # Unbuffered duplicate avoids holding the interpreter's stdin
                # buffer lock if the supervisor completes while still waiting.
                pipe = os.fdopen(os.dup(sys.stdin.fileno()), "rb", buffering=0)
                try:
                    run_supervisor(monitor, args.directory, args.deadline,
                                   controller_exited=_watch_controller_pipe(pipe),
                                   work_deadline_epoch=work_deadline_epoch)
                finally:
                    pipe.close()
            else:
                run_supervisor(monitor, args.directory, args.deadline,
                               work_deadline_epoch=work_deadline_epoch)
    finally:
        if os.name == "nt":
            ctypes.windll.kernel32.SetThreadExecutionState(0x80000000)


if __name__ == "__main__":
    main()
