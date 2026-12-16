"""Process-level checks for independent scraper supervision."""

import sys
import time
from pathlib import Path


def test_worker_restart_is_isolated_and_legacy_is_excluded(monkeypatch, tmp_path):
    from api import main

    data_dir = tmp_path / "data"
    pidfile = data_dir / "scraper.pid"
    specs = {
        "all": (pidfile, "scraper_stdout.log"),
        "hashtags": (data_dir / "hashtags_worker.pid", "hashtags_worker_stdout.log"),
        "users": (data_dir / "users_worker.pid", "users_worker_stdout.log"),
        "post-changes": (
            data_dir / "post_changes_worker.pid",
            "post_changes_worker_stdout.log",
        ),
    }
    helper = tmp_path / "worker.py"
    helper.write_text(
        f"""
import argparse
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, {str(main.PROJECT_ROOT)!r})
import main

parser = argparse.ArgumentParser()
parser.add_argument("--config")
parser.add_argument("--worker", default="all")
args = parser.parse_args()
main.PIDFILE = Path({str(pidfile)!r})
lockfiles = main._worker_lockfiles(args.worker)

class Logger:
    def error(self, *_args):
        pass

if not main._acquire_lockfiles(Logger(), lockfiles):
    raise SystemExit(23)

running = True
def stop(*_args):
    global running
    running = False

signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)
if hasattr(signal, "SIGBREAK"):
    signal.signal(signal.SIGBREAK, stop)

try:
    while running:
        time.sleep(0.05)
finally:
    main._release_lockfiles(lockfiles)
""",
        encoding="utf-8",
    )

    monkeypatch.setattr(main, "MAIN_PY", helper)
    monkeypatch.setattr(main, "VENV_PYTHON", Path(sys.executable))
    monkeypatch.setattr(main, "LOG_PATH", tmp_path / "logs" / "scraper.log")
    monkeypatch.setattr(main, "_SCRAPER_PROCESS_SPECS", specs)
    monkeypatch.setattr(main, "_scraper_procs", {})
    monkeypatch.setattr(main, "_scraper_log_fhs", {})
    monkeypatch.setattr(main, "_enabled_scraper_workers", lambda: ("hashtags", "users"))

    def wait_for(predicate, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return False

    try:
        first_hashtags = main._start_scraper_worker("hashtags")["pid"]
        users_pid = main._start_scraper_worker("users")["pid"]
        assert wait_for(lambda: main._pidfile_is_locked(specs["hashtags"][0]))
        assert wait_for(lambda: main._pidfile_is_locked(specs["users"][0]))

        assert main._stop_scraper_worker("hashtags")["status"] == "stopped"
        assert main._worker_process_status("users") == (True, users_pid)

        restarted_hashtags = main._start_scraper_worker("hashtags")["pid"]
        assert restarted_hashtags != first_hashtags
        assert wait_for(lambda: main._pidfile_is_locked(specs["hashtags"][0]))
        assert main._worker_process_status("users") == (True, users_pid)

        legacy = main._spawn_scraper("all")
        assert legacy.wait(timeout=10) == 23
        assert main._worker_process_status("hashtags")[0] is True
        assert main._worker_process_status("users") == (True, users_pid)
    finally:
        for worker in ("all", "hashtags", "users", "post-changes"):
            try:
                main._stop_scraper_worker(worker)
            except Exception:
                proc = main._scraper_procs.get(worker)
                if proc and proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
                main._close_scraper_log(worker)
