"""Offline checks for paired commands, accounting and comparison rules."""

from __future__ import annotations

from datetime import datetime, timedelta
from types import SimpleNamespace

import pilot


def settings(**overrides):
    args = SimpleNamespace(
        windows=[0, 30],
        compute_hour=36,
        service_hour=1,
        operator_pair=0,
        scenario="normal",
        gap=0,
        overlap=None,
        rounds=1,
        batch_feasible=False,
        min_saved=5,
        min_pairs=1,
        max_idle=1,
    )
    vars(args).update(overrides)
    return args


def test_retention_uses_entire_lifetime():
    t = datetime(2026, 1, 1)
    runs, rows = [], []
    for i, second in enumerate((0, 25)):
        runs.append({"identity": str(i), "receipt": {"request_id": str(i), "driver_id": "d", "app_id": "a"}})
        start = t + timedelta(seconds=second)
        rows.append(
            {
                **runs[-1]["receipt"],
                "id": str(i),
                "driver_uid": "uid",
                "state": "gone",
                "idle_seconds": 30,
                "created": t,
                "retired": t + timedelta(seconds=70),
                "created_at": start,
                "ended_at": start + timedelta(seconds=10),
            }
        )
    # Two ten-second leases, fifteen-second gap and thirty-five second final tail.
    assert pilot.account(rows, runs, 30) == (70, 50, {"1"}, {"uid"})
    assert pilot.account(rows, runs, 0) is None
    assert pilot.account(rows, runs[:1], 30) is None
    rows[-1]["state"] = "quarantined"
    assert pilot.account(rows, runs, 30) is None


def test_all_submissions_count_and_fastest_alternative_matters():
    def sample(seconds):
        jobs = [
            {
                "verified_s": seconds,
                "success": True,
                "reused": bool(i),
                "observation": "verified",
                "unassigned": False,
                "admission_timeout": False,
            }
            for i in range(2)
        ]
        return [{"jobs": jobs, "pair_s": seconds, "idle_s": 50, "cost": 2, "clean": True}]

    matrix = {
        "batch_thrift": sample(11),
        "fresh_thrift": sample(16),
        "fresh_connect": sample(22),
        "gateway_connect_0": sample(21),
        "gateway_connect_30": sample(10),
        "gateway_adbc_0": sample(20),
        "gateway_adbc_30": sample(12),
    }

    def row(**kwargs):
        return pilot.report(settings(**kwargs), matrix)["gateway_connect_30"]

    assert row()["gate"] == "meets_numeric_targets"
    assert row(batch_feasible=True)["gate"] == "below_target"
    assert row(min_saved=None)["gate"] == "targets_unset"
    assert row(min_pairs=2)["gate"] == "insufficient_pairs"
    assert row()["reuse_fraction"] == 0.5
    matrix["gateway_connect_30"][0]["jobs"][1].update(success=False, unassigned=True)
    assert row()["gate"] == "incomplete"
    assert row()["reuse_fraction"] == 0
    assert row()["unassigned"] == 1
    assert row()["cost_per_success"] == 2
    assert pilot.percentiles(range(1, 21)) == {"p50": 10, "p95": 19}


def test_managed_pair_reads_independent_proof(tmp_path):
    script = tmp_path / "fake"
    script.write_text("""#!/usr/bin/env python3
import json,sys,pathlib,uuid
a=sys.argv
receipt=pathlib.Path(a[a.index('--receipt-dir')+1])
receipt.mkdir()
doc={'cleanup':{'status':'deleted'},'stage':'cleaned','method':'thrift','dbt_exit_code':0,
     'server':{'run':{'driver_uid':str(uuid.uuid4())}}}
(receipt/'receipt.json').write_text(json.dumps(doc))
for i, word in enumerate(a):
    if word!='--args':
        continue
    kw=json.loads(a[i+1])
    if 'marker' in kw:
        print('PILOT_ACK_'+kw['marker'])
    else:
        print('PILOT_PROOF_'+kw['markers'][0]+'_verified')
        print('PILOT_PROOF_'+kw['markers'][1]+'_duplicate')
""")
    script.chmod(0o700)
    for mode in ("batch", "fresh"):
        pair = pilot.trial(
            settings(wrapper=script, profiles_dir=tmp_path, timeout=10),
            tmp_path / mode,
            (mode, "thrift", None),
            "pilot_x",
        )
        assert [job["success"] for job in pair["jobs"]] == [True, False]
        assert pair["jobs"][1]["observation"] == "duplicate"
        assert pair["clean"] and pair["cost"] > 0
    assert (tmp_path / "batch" / "both").is_dir()
    assert (tmp_path / "fresh" / "1").is_dir()
