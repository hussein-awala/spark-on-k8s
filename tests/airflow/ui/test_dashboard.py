from __future__ import annotations

from datetime import UTC, datetime, timedelta
from importlib.metadata import PackageNotFoundError, version
from types import SimpleNamespace
from unittest import mock
from uuid import UUID

import pytest

try:
    AIRFLOW_UI_SUPPORTED = tuple(int(x) for x in version("apache-airflow").split(".")[:2]) >= (3, 4)
except PackageNotFoundError:
    AIRFLOW_UI_SUPPORTED = False

pytestmark = pytest.mark.skipif(not AIRFLOW_UI_SUPPORTED, reason="Native task UI requires Airflow 3.4")


@pytest.fixture
def board(monkeypatch, tmp_path):
    from airflow.models.dynamic_region import DynamicRegion
    from fastapi.testclient import TestClient
    from spark_on_k8s.airflow.ui import backend, dashboard
    from spark_on_k8s.airflow.ui_config import UISettings
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    from sqlalchemy.schema import CreateTable

    engine = create_engine(f"sqlite:///{tmp_path / 'attempts.db'}")
    tasks = dashboard.TaskInstance.__table__
    with engine.begin() as connection:
        for table in (tasks, DynamicRegion.__table__):
            connection.execute(CreateTable(table, include_foreign_key_constraints=[]))

    def add(number, dag="allowed", operator="SparkOnK8SOperator", state="success", **overrides):
        with engine.begin() as connection:
            connection.execute(
                tasks.insert().values(
                    {
                        "id": UUID(int=number),
                        "dag_id": dag,
                        "task_id": "job",
                        "run_id": f"run-{number}",
                        "operator": operator,
                        "try_number": 2,
                        "start_date": datetime(2026, 1, 1, tzinfo=UTC),
                        "pool": "default",
                        "state": state,
                        **overrides,
                    }
                )
            )

    manager = mock.Mock()
    manager.get_authorized_dag_ids.return_value = {"allowed", "other", "no_tasks", "no_spark"}
    manager.is_authorized_dag.side_effect = lambda **kwargs: kwargs["details"].id != "no_tasks"
    monkeypatch.setattr(dashboard, "get_auth_manager", lambda: manager)
    monkeypatch.setattr(dashboard, "create_session", lambda: Session(engine))
    monkeypatch.setattr(
        dashboard.DagModel, "get_dag_id_to_team_name_mapping", mock.Mock(return_value={"allowed": "demo"})
    )
    monkeypatch.setattr(backend, "create_dag_bag", lambda: object())
    settings = UISettings("https://spark.example", dashboard_enabled=True, operator_subclasses=("TeamSpark",))
    app = backend.create_ui_app(settings)
    app.dependency_overrides[backend.get_user] = lambda: mock.sentinel.user
    with TestClient(app) as client:
        yield SimpleNamespace(client=client, manager=manager, add=add, app=app)
    engine.dispose()


def test_dashboard_filters_authorized_attempts_before_paging(board):
    from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails

    board.add(1, region_index=2)
    board.add(2, dag="other", operator="TeamSpark", state="deferred")
    board.add(3, dag="no_tasks")
    board.add(4, dag="private")
    board.add(5, dag="no_spark", operator="PythonOperator")
    board.add(6, working_set=None)
    board.add(7, try_number=0)
    board.add(8, start_date=None)
    response = board.client.get("/api/dashboard")
    assert response.status_code == 200
    assert response.headers["cache-control"] == "private, no-store"
    assert not response.json()["has_more"]
    first, second = response.json()["items"]
    assert first["dag_id"] == "other" and first["state"] == "deferred"
    assert second["run_id"] == "run-1"
    assert second["map_index"] == second["region_index"] == 2
    assert set(second) == {
        "id",
        "dag_id",
        "task_id",
        "run_id",
        "region_id",
        "region_index",
        "map_index",
        "try_number",
        "state",
        "start_date",
    }
    board.manager.get_authorized_dag_ids.assert_called_once_with(user=mock.sentinel.user, method="GET")
    assert {call.kwargs["details"].id for call in board.manager.is_authorized_dag.call_args_list} == {
        "allowed",
        "other",
        "no_tasks",
    }
    board.manager.is_authorized_dag.assert_any_call(
        user=mock.sentinel.user,
        method="GET",
        access_entity=DagAccessEntity.TASK_INSTANCE,
        details=DagDetails(id="allowed", team_name="demo"),
    )
    for dag_id in ("no_tasks", "private", "missing"):
        assert board.client.get("/api/dashboard", params={"dag_id": dag_id}).json() == {
            "items": [],
            "has_more": False,
        }


def test_dashboard_pages_ties_and_filters_airflow_state(board):
    for number in range(1, 12):
        board.add(number, state="failed" if number == 1 else "success")
    board.add(12, dag="other", state="up_for_retry", operator="SparkSqlOnK8SOperator")
    board.add(13, state="running", start_date=datetime(2026, 1, 1, tzinfo=UTC) - timedelta(days=1))
    first = board.client.get("/api/dashboard").json()
    assert first["has_more"]
    assert [row["run_id"] for row in first["items"]] == [f"run-{n}" for n in range(12, 2, -1)]
    last = first["items"][-1]
    board.add(14)
    second = board.client.get(
        "/api/dashboard", params={"before": last["start_date"], "before_id": last["id"]}
    ).json()
    assert not second["has_more"]
    assert [row["run_id"] for row in second["items"]] == ["run-2", "run-1", "run-13"]
    for params, expected in [
        ({"state": "active"}, ["run-13"]),
        ({"state": "failed"}, ["run-12", "run-1"]),
        ({"state": "failed", "dag_id": "allowed"}, ["run-1"]),
    ]:
        rows = board.client.get("/api/dashboard", params=params).json()["items"]
        assert [row["run_id"] for row in rows] == expected


def test_dashboard_rejects_invalid_queries_and_requires_login(board):
    for params in [
        {"state": "succeeded"},
        {"before_id": str(UUID(int=7))},
        {"before": "2026-01-01T00:00:00"},
    ]:
        assert board.client.get("/api/dashboard", params=params).status_code == 422
    board.app.dependency_overrides.clear()
    assert board.client.get("/api/dashboard").status_code in {401, 403}
    board.manager.get_authorized_dag_ids.assert_not_called()
