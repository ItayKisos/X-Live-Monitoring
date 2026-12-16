"""Smoke tests for the health and config endpoints."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace


def test_health_returns_200(client):
    resp = client.get("/api/health")
    assert resp.status_code == 200
    data = resp.json()
    assert "status" in data
    assert "checks" in data


def test_post_check_coverage_uses_db_schedule(monkeypatch):
    from api.routers import health
    from src.scraper import post_check_schedule

    expected = {"status": "ok", "total": 3}
    monkeypatch.setattr(health, "get_engine", lambda: "engine")
    monkeypatch.setattr(health, "get_suffix", lambda: "live")
    monkeypatch.setattr(
        post_check_schedule,
        "coverage",
        lambda engine, suffix: expected if (engine, suffix) == ("engine", "live") else {},
    )

    assert health._check_post_check_coverage() == expected


def test_config_returns_200_or_404(client):
    resp = client.get("/api/config")
    assert resp.status_code in (200, 404)


def test_scraper_status_returns_200(client):
    resp = client.get("/api/scraper/status")
    assert resp.status_code == 200
    data = resp.json()
    assert "running" in data


def test_scraper_status_reports_external_process(client, monkeypatch):
    from api import main

    monkeypatch.setattr(main, "_scraper_process_status", lambda: (True, None))
    assert client.get("/api/scraper/status").json() == {"running": True, "external": True}


def test_structured_config_exposes_worker_defaults(monkeypatch, tmp_path):
    from api import main

    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "monitor_interval_seconds: 75\ndb:\n  enabled: true\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(main, "CONFIG_PATH", config_path)

    settings = main.get_config_structured()["settings"]

    assert settings["hashtags_worker_enabled"] is True
    assert settings["hashtags_worker_interval_seconds"] == 75
    assert settings["users_worker_interval_seconds"] == 75
    assert settings["post_changes_worker_enabled"] is True
    assert settings["post_changes_worker_interval_seconds"] == 75


def test_worker_status_uses_locked_pidfile(monkeypatch, tmp_path):
    from api import main

    pidfile = tmp_path / "hashtags_worker.pid"
    pidfile.write_text("4321", encoding="utf-8")
    monkeypatch.setitem(
        main._SCRAPER_PROCESS_SPECS,
        "hashtags",
        (pidfile, "hashtags_worker_stdout.log"),
    )
    monkeypatch.setattr(main, "_pidfile_is_locked", lambda _path: True)
    monkeypatch.setattr(main, "_scraper_procs", {})

    assert main._worker_process_status("hashtags") == (True, 4321)


def test_worker_status_endpoints(client, monkeypatch):
    from api import main

    statuses = {
        worker: {"enabled": worker != "post-changes", "running": worker == "users"}
        for worker in main.SCRAPER_WORKERS
    }
    monkeypatch.setattr(main, "_scraper_worker_statuses", lambda: statuses)

    assert client.get("/api/scraper/workers").json() == {"workers": statuses}
    assert client.get("/api/scraper/workers/users/status").json() == statuses["users"]
    assert client.get("/api/scraper/workers/unknown/status").status_code == 404


def test_worker_status_reports_health_and_policy(monkeypatch):
    from api import main

    last_cycle = datetime(2026, 10, 11, 10, tzinfo=timezone.utc)
    config = SimpleNamespace(
        chrome_debug_address="127.0.0.1:9222",
        monitor_interval_seconds=60,
        hashtag_batch_size=2,
        hashtags=["one", "two", "three"],
        max_post_checks_per_cycle=20,
        hashtags_worker_enabled=True,
        hashtags_worker_interval_seconds=90,
        users_worker_enabled=True,
        users_worker_interval_seconds=120,
        post_changes_worker_enabled=False,
        post_changes_worker_interval_seconds=180,
        db=SimpleNamespace(enabled=False),
    )
    reports = {
        worker: {
            "last_cycle_started_at": last_cycle,
            "last_cycle_at": last_cycle,
            "last_successful_cycle_at": last_cycle,
            "last_error_at": None,
            "last_error": None,
            "throughput": {
                "window_seconds": 3600,
                "cycles": 1,
                "tweets": 2,
                "profiles": 3,
                "changes": 4,
            },
        }
        for worker in main.SCRAPER_WORKERS
    }
    monkeypatch.setattr(main, "load_config", lambda _path: config)
    monkeypatch.setattr(main, "_worker_cycle_reports", lambda: reports)
    monkeypatch.setattr(
        main,
        "_worker_coverages",
        lambda: {
            "users": {"eligible": 48, "backlog": 12, "attempted_24h": 36, "actual_rate": 2.0},
            "post-changes": {"backlog": 7, "successful_last_hour": 5},
        },
    )
    monkeypatch.setattr(main, "_worker_process_status", lambda _worker: (True, 123))
    monkeypatch.setattr(main, "_chrome_reachable", lambda _host, port: port == 9223)
    monkeypatch.setattr(main, "_scraper_procs", {})

    statuses = main._scraper_worker_statuses()

    assert statuses["hashtags"]["backlog"] == 3
    assert statuses["hashtags"]["batch_policy"] == {"mode": "rotating", "size": 2}
    assert statuses["users"]["batch_policy"] == {"mode": "daily_dynamic", "size": 1}
    assert statuses["users"]["throughput"]["subjects_per_hour"] == 2.0
    assert statuses["users"]["chrome_reachable"] is True
    assert statuses["post-changes"]["backlog"] == 7
    assert statuses["post-changes"]["available"] is False
    assert statuses["post-changes"]["unavailable_reason"] == "Database persistence is disabled"
    assert statuses["post-changes"]["next_due_at"] == "2026-10-11T10:03:00+00:00"
    assert statuses["post-changes"]["log_name"] == "post_changes_worker.log"


def test_worker_cycle_reports_aggregate_existing_metrics(monkeypatch):
    from sqlalchemy import create_engine, text

    from api import main

    engine = create_engine("sqlite+pysqlite:///:memory:")
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE scraper_metrics_live (
                id INTEGER PRIMARY KEY,
                worker TEXT NOT NULL,
                started_at DATETIME NOT NULL,
                finished_at DATETIME NOT NULL,
                tweets_fetched INTEGER NOT NULL,
                profiles_fetched INTEGER NOT NULL,
                changes_detected INTEGER NOT NULL,
                failures INTEGER NOT NULL,
                notes TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO scraper_metrics_live VALUES
              (1, 'hashtags', :started1, :finished1, 4, 0, 0, 0, NULL),
              (2, 'hashtags', :started2, :finished2, 1, 0, 0, 1, 'rate_limited')
        """), {
            "started1": now - timedelta(minutes=20),
            "finished1": now - timedelta(minutes=19),
            "started2": now - timedelta(minutes=10),
            "finished2": now - timedelta(minutes=9),
        })
    monkeypatch.setattr(main, "_get_engine", lambda: engine)
    monkeypatch.setattr(main, "_get_suffix", lambda: "live")

    report = main._worker_cycle_reports()["hashtags"]

    assert report["throughput"]["cycles"] == 2
    assert report["throughput"]["tweets"] == 5
    assert report["last_error"] == "rate_limited"


def test_logs_select_worker_file_and_reject_unknown(monkeypatch, tmp_path):
    import pytest
    from fastapi import HTTPException

    from api import main

    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    (log_dir / "users_worker.log").write_text("first\nsecond\n", encoding="utf-8")
    monkeypatch.setattr(main, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(main, "LOG_PATH", log_dir / "scraper.log")

    payload = main.get_logs(lines=1, worker="users")

    assert payload == {
        "worker": "users",
        "log_name": "users_worker.log",
        "lines": ["second"],
        "total_lines": 2,
    }
    with pytest.raises(HTTPException, match="Unknown scraper worker"):
        main._worker_log_path("unknown")


def test_aggregate_status_requires_every_enabled_worker(monkeypatch):
    from api import main

    states = {
        "all": (False, None),
        "hashtags": (True, 11),
        "users": (False, None),
        "post-changes": (False, None),
    }
    monkeypatch.setattr(main, "_enabled_scraper_workers", lambda: ("hashtags", "users"))
    monkeypatch.setattr(main, "_worker_process_status", lambda worker: states[worker])

    assert main._scraper_process_status() == (False, None)
    assert main._any_scraper_process_running() is True


def test_aggregate_start_only_starts_enabled_missing_workers(monkeypatch):
    from api import main

    running = {"all": (False, None), "hashtags": (False, None), "users": (True, 22)}
    started = []
    monkeypatch.setattr(main, "_enabled_scraper_workers", lambda: ("hashtags", "users"))
    monkeypatch.setattr(main, "_worker_process_status", lambda worker: running[worker])
    monkeypatch.setattr(
        main,
        "_spawn_scraper",
        lambda worker: started.append(worker) or SimpleNamespace(pid=11),
    )

    result = main.scraper_start()

    assert result["status"] == "started"
    assert result["workers"]["users"]["status"] == "already_running"
    assert started == ["hashtags"]


def test_spawn_uses_selected_worker_and_separate_stdout(monkeypatch, tmp_path):
    from api import main

    captured = {}

    def popen(command, **kwargs):
        captured.update(command=command, **kwargs)
        return SimpleNamespace(pid=11)

    monkeypatch.setattr(main, "PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(main, "LOG_PATH", tmp_path / "logs" / "scraper.log")
    monkeypatch.setattr(main, "MAIN_PY", tmp_path / "main.py")
    monkeypatch.setattr(main.subprocess, "Popen", popen)
    monkeypatch.setattr(main, "_scraper_procs", {})
    monkeypatch.setattr(main, "_scraper_log_fhs", {})

    main._spawn_scraper("users", tmp_path / "config.yaml")

    assert captured["command"][-2:] == ["--worker", "users"]
    assert captured["stdout"].name.endswith("users_worker_stdout.log")
    main._close_scraper_log("users")


def test_stop_all_is_idempotent(monkeypatch):
    from api import main

    stopped = []
    monkeypatch.setattr(
        main,
        "_stop_scraper_worker",
        lambda worker: stopped.append(worker)
        or {"status": "already_stopped", "worker": worker},
    )

    result = main.scraper_stop()

    assert result["status"] == "already_stopped"
    assert stopped == ["all", "hashtags", "users", "post-changes"]


def test_start_and_stop_all_continue_after_one_worker_error(monkeypatch):
    from api import main

    started = []
    stopped = []
    monkeypatch.setattr(main, "_worker_process_status", lambda _worker: (False, None))
    monkeypatch.setattr(main, "_enabled_scraper_workers", lambda: ("hashtags", "users"))

    def start(worker):
        started.append(worker)
        if worker == "hashtags":
            raise OSError("start failed")
        return {"status": "started", "worker": worker, "pid": 22}

    def stop(worker):
        stopped.append(worker)
        if worker == "hashtags":
            raise OSError("stop failed")
        return {"status": "already_stopped", "worker": worker}

    monkeypatch.setattr(main, "_start_scraper_worker", start)
    start_result = main.scraper_start()
    monkeypatch.setattr(main, "_stop_scraper_worker", stop)
    stop_result = main.scraper_stop()

    assert started == ["hashtags", "users"]
    assert start_result["status"] == "partial"
    assert start_result["workers"]["hashtags"]["status"] == "error"
    assert start_result["workers"]["users"]["status"] == "started"
    assert stopped == ["all", "hashtags", "users", "post-changes"]
    assert stop_result["status"] == "error"


def test_external_worker_can_be_stopped_from_pidfile(monkeypatch):
    from api import main

    locks = iter((True, False, False))
    signals = []
    monkeypatch.setattr(main, "_pidfile_is_locked", lambda _path: next(locks))
    monkeypatch.setattr(main, "_read_pidfile", lambda _path: 4321)
    monkeypatch.setattr(main, "_scraper_procs", {})
    monkeypatch.setattr(main.os, "kill", lambda pid, sig: signals.append((pid, sig)))

    result = main._stop_scraper_worker("hashtags")

    assert result == {"status": "stopped", "worker": "hashtags", "pid": 4321}
    assert signals and signals[0][0] == 4321
