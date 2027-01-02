"""Build bounded notification previews. No network, routing or credential handling."""

from __future__ import annotations

from spark_on_k8s.diagnostics import _CHECKS
from spark_on_k8s.evidence import _validate_incident

_AIRFLOW = {
    "detached": "Airflow detached. Spark outcome unknown.",
    "cleanup_failed_after_success": "Airflow cleanup failed after Spark succeeded.",
    "driver_failed": "Airflow reported Spark failure.",
    "driver_unknown": "Airflow could not determine the driver outcome.",
    "startup_timeout": "Airflow reached the Spark startup timeout.",
    "observation_error": "The Airflow trigger could not observe Spark.",
}


def _parse(event: dict) -> tuple[str | None, dict | None]:
    outcome = None
    if not isinstance(event, dict) or type(event.get("schema_version")) is not int:
        raise ValueError("Invalid incident")
    if event.get("operation") == "airflow_incident":
        fields = {"schema_version", "operation", "outcome", "inspection"}
        if set(event) != fields or event["schema_version"] != 1:
            raise ValueError("Invalid Airflow incident")
        outcome = event["outcome"]
        event = event["inspection"]
        if not isinstance(outcome, str) or outcome not in _AIRFLOW:
            raise ValueError("Invalid Airflow outcome")
        if outcome in {"detached", "cleanup_failed_after_success"}:
            if event is not None:
                raise ValueError("Unexpected inspection")
            return outcome, None
    try:
        # A standalone inspection has no capture provenance. Apply the
        # largest supported collection limits and omit its timestamp.
        _validate_incident(event, {"pod_limit": 50, "event_limit": 200})
    except (ValueError, TypeError):
        raise ValueError("Invalid incident report") from None
    return outcome, event


def render_notification(event: dict, *, format: str = "webhook") -> dict:
    """Project a run_inspect success or an Airflow callback event to a JSON payload (experimental)."""
    outcome, report = _parse(event)
    groups = sorted(
        report["findings"] if report else [],
        key=lambda item: (
            item["severity"] != "error",
            item["attempt"] != "current",
            item["pod_role"] != "driver",
            item["container_class"] != "main",
            item["code"],
        ),
    )
    findings = groups[:3]
    omitted = len(groups) - len(findings)
    checks = list(dict.fromkeys(_CHECKS[item["code"]] for item in findings))
    if format == "webhook":
        return {
            "schema_version": 1,
            "kind": "spark_incident",
            "airflow_outcome": outcome,
            "driver_phase": report["driver_phase"] if report else None,
            "coverage_incomplete": report["coverage"]["incomplete"] if report else None,
            "findings": [dict(item) for item in findings],
            "omitted_groups": omitted,
            "next_checks": checks,
            "output_verification": "unknown",
        }

    lines = [_AIRFLOW[outcome]] if outcome else []
    if report:
        lines.append(f"Spark driver {report['driver_phase']}.")
        if report["coverage"]["incomplete"]:
            lines.append("Observation incomplete.")
        for item in findings:
            lines.append(
                f"{item['code'].replace('_', ' ')} ({item['pod_role']} pod, "
                f"{item['container_class']} container, {item['attempt']} attempt, count {item['count']})."
            )
        if omitted:
            lines.append(f"{omitted} more finding group{'s' if omitted != 1 else ''} omitted.")
        if checks:
            lines.append("Next checks include " + ", ".join(item.replace("_", " ") for item in checks) + ".")
    else:
        lines.append("No driver snapshot.")
    lines.append("Output unverified.")
    text = "\n".join(lines)
    if format == "slack":
        return {"text": text}
    if format == "teams":
        card = {
            "type": "AdaptiveCard",
            "version": "1.2",
            "body": [{"type": "TextBlock", "text": text, "wrap": True}],
        }
        return {
            "type": "message",
            "attachments": [
                {
                    "contentType": "application/vnd.microsoft.card.adaptive",
                    "contentUrl": None,
                    "content": card,
                }
            ],
        }
    raise ValueError("Unknown notification format")
