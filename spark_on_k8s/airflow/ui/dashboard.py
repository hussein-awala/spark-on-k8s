"""Airflow task index. Spark data still goes through the authorized task endpoints."""

from __future__ import annotations

from typing import Annotated, Literal
from uuid import UUID  # noqa: TC003 -- FastAPI resolves runtime annotations.

from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.api_fastapi.core_api.security import GetUserDep  # noqa: TC002 -- FastAPI dependency.
from airflow.models.dag import DagModel
from airflow.models.task_coordinates import public_map_index_expression
from airflow.models.taskinstance import TaskInstance
from airflow.utils.session import create_session
from fastapi import Query, Request, Response
from pydantic import AwareDatetime  # noqa: TC002 -- FastAPI query parameter.
from sqlalchemy import and_, or_, select

from spark_on_k8s.airflow.ui.task_binding import failure

PAGE_SIZE = 10


def readable_dags(user, dag_id, session, attempts) -> set[str]:
    # Apply both checks *before* pagination. An extra page must not reveal that a
    # DAG has attempts whose task instances the viewer cannot read.
    manager = get_auth_manager()
    dags = manager.get_authorized_dag_ids(user=user, method="GET")
    if dag_id:
        dags = dags.intersection({dag_id})
    else:
        # Limit the more specific authorization callbacks to DAGs with matching
        # Spark attempts. Use one team lookup rather than a query per DAG.
        candidates = attempts.with_only_columns(TaskInstance.dag_id).where(TaskInstance.dag_id.in_(dags))
        dags = set(session.scalars(candidates.distinct()))
    teams = DagModel.get_dag_id_to_team_name_mapping(list(dags), session=session)
    return {
        name
        for name in dags
        if manager.is_authorized_dag(
            user=user,
            method="GET",
            access_entity=DagAccessEntity.TASK_INSTANCE,
            details=DagDetails(id=name, team_name=teams.get(name)),
        )
    }


def dashboard(
    request: Request,
    response: Response,
    user: GetUserDep,
    dag_id: Annotated[str | None, Query(min_length=1, max_length=250)] = None,
    state: Literal["active", "failed"] | None = None,
    before: AwareDatetime | None = None,
    before_id: UUID | None = None,
):
    """Page current attempts by start time, breaking ties on the attempt UUID."""
    if (before is None) != (before_id is None):
        raise failure("invalid_cursor", "Supply the start time and task instance ID together.", 422)
    response.headers["Cache-Control"] = "private, no-store"
    with create_session() as session:
        ti = TaskInstance
        # Select only task metadata. Never read or return XCom values from this index.
        query = select(
            ti.id,
            ti.dag_id,
            ti.run_id,
            ti.task_id,
            ti.region_id,
            ti.region_index,
            public_map_index_expression(ti).label("map_index"),
            ti.try_number,
            ti.start_date,
            ti.state,
        ).where(
            ti.operator.in_(request.app.state.settings.task_operators),
            ti.try_number > 0,
            ti.start_date.is_not(None),
        )
        if state == "active":
            query = query.where(ti.state.in_(["running", "deferred", "up_for_reschedule", "restarting"]))
        elif state == "failed":
            query = query.where(ti.state.in_(["failed", "up_for_retry"]))
        if before is not None:
            query = query.where(or_(ti.start_date < before, and_(ti.start_date == before, ti.id < before_id)))
        dags = readable_dags(user, dag_id, session, query)
        query = query.where(ti.dag_id.in_(dags))
        rows = (
            session.execute(query.order_by(ti.start_date.desc(), ti.id.desc()).limit(PAGE_SIZE + 1))
            .mappings()
            .all()
        )
    return {"items": [dict(row) for row in rows[:PAGE_SIZE]], "has_more": len(rows) > PAGE_SIZE}
