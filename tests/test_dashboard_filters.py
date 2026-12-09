"""Dashboard snapshots must include old tasks and count the entire database."""

from collections import Counter
from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient

from server.main import create_app
from shared.models import TaskCreate, TaskStatus


def test_dashboard_snapshot_totals_history_and_terminal_timestamp(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        db, engine = app.state.db, app.state.engine
        headers = {"Authorization": "Bearer adm"}
        empty = client.get("/api/ui/overview", headers=headers).json()
        assert empty["total"] == 0
        assert empty["by_status"] == {status.value: 0 for status in TaskStatus}

        old = engine.create_task(TaskCreate(title="Historical cancellation", draft=True))
        engine.cancel_task(old["id"], "fixture")
        finished_at = (datetime.now(timezone.utc) - timedelta(days=40)).isoformat()
        # Metadata updates must not make an old terminal task look newly ended.
        db.update_task(old["id"], finished_at=finished_at)
        active = engine.create_task(TaskCreate(title="Old active draft", draft=True))
        for index in range(305):
            engine.create_task(TaskCreate(title=f"Newer draft {index}", draft=True))

        snapshot = client.get("/api/ui/overview", headers=headers).json()
        rows = db._conn.execute("SELECT id, status FROM tasks").fetchall()
        counts = {status.value: 0 for status in TaskStatus}
        counts.update(Counter(row["status"] for row in rows))
        assert snapshot["total"] == len(rows) == 307
        assert snapshot["by_status"] == counts
        assert sum(snapshot["by_status"].values()) == snapshot["total"]
        assert {task["id"] for task in snapshot["tasks"]} == {row["id"] for row in rows}
        assert active["id"] in {task["id"] for task in snapshot["tasks"]}
        historical = next(task for task in snapshot["tasks"] if task["id"] == old["id"])
        assert historical["finished_at"] == finished_at
        assert historical["updated_at"] > finished_at
