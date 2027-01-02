"""Private, replica-independent observations for a rolling hour on the PostgreSQL clock."""

from __future__ import annotations

from pydantic import BaseModel


class Fleet(BaseModel):
    # These are the only fields the operator API and Prometheus may expose.
    driver_limit: int
    saturated_profiles: int
    idle_drivers: int
    deleting_drivers: int
    quarantined_drivers: int
    starting_leases: int
    submissions_1h: int
    busy_submissions_1h: int
    startup_timeouts_1h: int
    grants_1h: int
    warm_grants_1h: int
    warm_ratio_1h: float | None
    ready_p50_seconds_1h: float | None
    ready_p95_seconds_1h: float | None
    idle_driver_seconds_1h: float
    idle_cpu_core_seconds_1h: float
    idle_memory_gib_seconds_1h: float
    idle_unpriced_seconds_1h: float
    retire_idle_expiry_1h: int
    retire_drain_1h: int
    retire_startup_1h: int
    retire_verification_1h: int
    retire_other_1h: int
    cleanup_retries_1h: int
    cleaned_drivers_1h: int
    unconfirmed_operations_1h: int


def prune(db):
    # Work in small batches. Skip locked rows to avoid blocking incoming requests.
    for table, field in (("gateway_demand", "submitted_at"), ("gateway_observations", "observed_at")):
        db.execute(
            f"""DELETE FROM {table} WHERE ctid IN (
                SELECT ctid FROM {table} WHERE {field} < now() - interval '2 hours'
                ORDER BY {field} LIMIT 4096 FOR UPDATE SKIP LOCKED)"""
        )


def observe(db, policies) -> Fleet:
    # Called inside the same read-only snapshot as the active fleet counts.
    active = db.execute(
        """SELECT profile, count(*) AS used,
                  count(*) FILTER (WHERE state='idle') AS idle,
                  count(*) FILTER (WHERE state='deleting') AS deleting,
                  count(*) FILTER (WHERE state='quarantined') AS quarantined
           FROM gateway_drivers WHERE state <> 'gone' GROUP BY profile"""
    ).fetchall()
    demand = db.execute(
        """SELECT count(*) AS submissions_1h,
                  count(*) FILTER (WHERE busy) AS busy_submissions_1h,
                  count(*) FILTER (WHERE timed_out) AS startup_timeouts_1h,
                  count(ready_at) AS grants_1h,
                  count(*) FILTER (WHERE warm) AS warm_grants_1h,
                  avg(warm::int) AS warm_ratio_1h,
                  percentile_cont(0.5) WITHIN GROUP (ORDER BY elapsed) AS ready_p50_seconds_1h,
                  percentile_cont(0.95) WITHIN GROUP (ORDER BY elapsed) AS ready_p95_seconds_1h
           FROM (SELECT *, CASE WHEN ready_at IS NOT NULL THEN
                       greatest(0,extract(epoch FROM ready_at-submitted_at))::float8 END AS elapsed
                 FROM gateway_demand WHERE submitted_at >= now() - interval '1 hour') d"""
    ).fetchone()
    events = db.execute(
        """WITH recent AS (
             SELECT * FROM gateway_observations WHERE observed_at >= now() - interval '1 hour'
           ), idle AS (
             SELECT cores,mib,greatest(0,extract(epoch FROM
                 least(now(),observed_at) - greatest(idle_since,now() - interval '1 hour'))) AS seconds
             FROM (
                SELECT cores,mib,idle_since,observed_at FROM recent WHERE event='idle'
                UNION ALL
                SELECT requested_cores,requested_mib,updated_at,now()
                FROM gateway_drivers WHERE state='idle'
             ) spans
           )
           SELECT (SELECT count(*) FROM gateway_leases WHERE state='starting') AS starting_leases,
                  (SELECT coalesce(sum(seconds),0) FROM idle) AS idle_driver_seconds_1h,
                  (SELECT coalesce(sum(seconds*cores),0) FROM idle) AS idle_cpu_core_seconds_1h,
                  (SELECT coalesce(sum(seconds*mib),0)/1024 FROM idle) AS idle_memory_gib_seconds_1h,
                  (SELECT coalesce(sum(seconds),0) FROM idle WHERE cores IS NULL OR mib IS NULL)
                    AS idle_unpriced_seconds_1h,
                  count(*) FILTER (WHERE event='idle_expiry') AS retire_idle_expiry_1h,
                  count(*) FILTER (WHERE event='drain') AS retire_drain_1h,
                  count(*) FILTER (WHERE event='startup') AS retire_startup_1h,
                  count(*) FILTER (WHERE event='verification') AS retire_verification_1h,
                  count(*) FILTER (WHERE event='retired') AS retire_other_1h,
                  count(*) FILTER (WHERE event='retry') AS cleanup_retries_1h,
                  count(*) FILTER (WHERE event='cleaned') AS cleaned_drivers_1h,
                  count(*) FILTER (WHERE event='unconfirmed') AS unconfirmed_operations_1h
           FROM recent"""
    ).fetchone()
    return Fleet(
        driver_limit=sum(p.max_drivers for p in policies.values()),
        saturated_profiles=sum(
            row["used"] >= policies[row["profile"]].max_drivers
            for row in active
            if row["profile"] in policies
        ),
        idle_drivers=sum(row["idle"] for row in active),
        deleting_drivers=sum(row["deleting"] for row in active),
        quarantined_drivers=sum(row["quarantined"] for row in active),
        **demand,
        **events,
    )
