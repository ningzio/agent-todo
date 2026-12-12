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


def test_dashboard_space_snapshot_filters_by_fixed_repo_mapping(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        engine = app.state.engine
        headers = {"Authorization": "Bearer adm"}
        expected = {
            "agenthub": engine.create_task(TaskCreate(title="AgentHub", repo="agent-todo")),
            "mandou": engine.create_task(TaskCreate(title="漫读", repo="rss-pipeline")),
            "testbox": engine.create_task(TaskCreate(title="测试", repo="testbox")),
            "inbox-null": engine.create_task(TaskCreate(title="未归类无仓库")),
            "inbox-other": engine.create_task(TaskCreate(title="未归类其他仓库", repo="legacy-repo")),
        }

        for space_id, task in (("agenthub", expected["agenthub"]), ("mandou", expected["mandou"]), ("testbox", expected["testbox"])):
            snapshot = client.get(f"/api/ui/overview?space_id={space_id}", headers=headers)
            assert snapshot.status_code == 200
            payload = snapshot.json()
            assert payload["space_id"] == space_id
            assert payload["total"] == 1
            assert [row["id"] for row in payload["tasks"]] == [task["id"]]
            assert sum(payload["by_status"].values()) == payload["total"]
            assert {space["id"] for space in payload["spaces"]} == {"agenthub", "mandou", "testbox", "inbox"}

        inbox = client.get("/api/ui/overview?space_id=inbox", headers=headers).json()
        assert inbox["total"] == 2
        assert {row["id"] for row in inbox["tasks"]} == {expected["inbox-null"]["id"], expected["inbox-other"]["id"]}
        assert client.get("/api/ui/overview?space_id=all", headers=headers).status_code == 422


def test_dashboard_space_scopes_workers_details_and_live_events(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        db, engine = app.state.db, app.state.engine
        headers = {"Authorization": "Bearer adm"}
        agenthub = engine.create_task(TaskCreate(title="AgentHub running", repo="agent-todo"))
        mandou = engine.create_task(TaskCreate(title="漫读 running", repo="rss-pipeline"))
        for task in (agenthub, mandou):
            db.update_task(task["id"], status="running", locked_by_worker_id="shared-worker",
                           stage_executor="codex", session_refs={"execute": {"worker_id": "shared-worker"}})
        db.heartbeat("shared-worker", "Shared", ["codex"], 4, [agenthub["id"], mandou["id"]], {}, 90,
                     running_by_executor={"codex": 2})
        db.heartbeat("mandou-only", "Mandou only", ["codex"], 2, [], {}, 90)
        db.add_event(agenthub["id"], "executor:fixture", "progress", "agenthub-only")
        db.add_event(mandou["id"], "executor:fixture", "progress", "mandou-only")

        overview = client.get("/api/ui/overview?space_id=agenthub", headers=headers).json()
        assert overview["total"] == 1
        assert [worker["id"] for worker in overview["workers"]] == ["shared-worker"]
        assert overview["workers"][0]["running_count"] == 1
        assert overview["workers"][0]["running_by_executor"] == {"codex": 1}
        assert overview["event_cursor"] == db.global_event_page(0, 500, "agenthub")["head_id"]

        assert client.get(f"/api/ui/tasks/{agenthub['id']}?space_id=agenthub", headers=headers).status_code == 200
        assert client.get(f"/api/ui/tasks/{agenthub['id']}?space_id=mandou", headers=headers).status_code == 404
        assert client.get(f"/api/ui/tasks/{agenthub['id']}?space_id=unknown", headers=headers).status_code == 422
        assert client.post(
            f"/api/ui/tasks/{agenthub['id']}/cancel?space_id=mandou",
            headers=headers,
            json={"reason": "wrong space"},
        ).status_code == 404

        created = client.post(
            "/api/ui/tasks?space_id=mandou", headers=headers,
            json={"title": "Created in Mandou"},
        )
        assert created.status_code == 200
        assert db.get_task(created.json()["id"])["repo"] == "rss-pipeline"
        assert client.post(
            "/api/ui/tasks?space_id=inbox", headers=headers,
            json={"title": "Cross-space repo", "repo": "agent-todo"},
        ).status_code == 422

        events = client.get("/api/ui/events?space_id=agenthub&after_id=0", headers=headers).json()
        assert {event["task_id"] for event in events["events"]} == {agenthub["id"]}
        assert all("mandou-only" not in str(event) for event in events["events"])


def test_outbox_scopes_before_limiting_and_preserves_global_order(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        db, engine = app.state.db, app.state.engine
        tasks = {
            repo: engine.create_task(TaskCreate(title=f"Outbox {repo}", repo=repo, draft=True))
            for repo in ("agent-todo", "rss-pipeline", "testbox", None, "legacy-repo")
        }
        expected = {}
        for repo, task in tasks.items():
            expected[repo] = db.insert_outbox({
                "task_id": task["id"], "trigger_event": "blocked", "recipient": "fixture@example.test",
                "subject": "Older failed notification", "body": "fixture", "status": "failed",
                "scheduled_for": "2000-01-01T00:00:00+00:00",
            })
        for _ in range(101):
            db.insert_outbox({
                "task_id": tasks["rss-pipeline"]["id"], "trigger_event": "blocked",
                "recipient": "fixture@example.test", "subject": "Newer other-space notification",
                "body": "fixture", "scheduled_for": "2000-01-01T00:00:00+00:00",
            })
        headers = {"Authorization": "Bearer adm"}
        for space, repos in (("agenthub", ["agent-todo"]), ("testbox", ["testbox"]),
                            ("inbox", ["legacy-repo", None])):
            response = client.get(f"/api/ui/outbox?space_id={space}", headers=headers)
            assert response.status_code == 200
            assert [row["id"] for row in response.json()["outbox"]] == [expected[repo] for repo in repos]
        global_rows = client.get("/api/ui/outbox", headers=headers).json()["outbox"]
        scoped_rows = client.get("/api/ui/outbox?space_id=mandou", headers=headers).json()["outbox"]
        assert len(global_rows) == len(scoped_rows) == 100
        assert global_rows == scoped_rows
        assert client.get("/api/ui/outbox?space_id=unknown", headers=headers).status_code == 422
