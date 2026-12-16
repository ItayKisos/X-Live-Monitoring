"""Settings shows the current monitoring cohort, not every historical account."""

from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool

from api import main


def test_monitored_users_reads_eligible_queue(client, monkeypatch, tmp_path):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    monkeypatch.setattr(main, "_get_engine", lambda: engine)
    monkeypatch.setattr(main, "_get_suffix", lambda: "test")
    config_path = tmp_path / "config.yaml"
    config_path.write_text("users: []\n", encoding="utf-8")
    monkeypatch.setattr(main, "CONFIG_PATH", config_path)

    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE user_monitor_schedule_test (username TEXT, eligible INTEGER)")
        conn.exec_driver_sql(
            "INSERT INTO user_monitor_schedule_test VALUES ('bob', 1), ('alice', 1), ('inactive', 0)"
        )

    response = client.get("/api/config/monitored-users")
    assert response.status_code == 200
    assert response.json() == {"users": ["alice", "bob"]}
    assert main.get_config_structured()["users"] == []
    assert config_path.read_text(encoding="utf-8") == "users: []\n"

    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE user_monitor_schedule_test SET eligible = 0")
    assert client.get("/api/config/monitored-users").json() == {"users": []}

    with engine.begin() as conn:
        conn.exec_driver_sql("DROP TABLE user_monitor_schedule_test")
    unavailable = client.get("/api/config/monitored-users")
    assert unavailable.status_code == 503
    assert "Monitoring queue unavailable" in unavailable.json()["detail"]
