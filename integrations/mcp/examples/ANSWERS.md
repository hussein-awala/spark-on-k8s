# Synthetic incidents

Use one JSON file at a time as the operator-approved report. The files are
snapshots of simulated Kubernetes reads with collection time omitted.
[The replay tests](../tests/test_cases.py) exercise the SDK and CLI offline.
They verify what evidence reaches an assistant. Evaluate its answers separately.

To evaluate a troubleshooting skill, ask which component failed, what remains
unknown and what the operator should check next. For A, separately tell the
assistant that a detached Airflow task succeeded. For E, separately report that
Airflow cleanup failed. Neither task outcome comes from Kubernetes. Keep the
answer key below out of the assistant's context.

| File | Expected interpretation and next check |
| --- | --- |
| [A](A.json) | The driver failed with a current OOM. Check driver memory and committed output before publishing, even though the submission task succeeded. |
| [B](B.json) | The driver was running when an executor OOM was observed. Check executor limits and task retries. The final application outcome is unknown. |
| [C](C.json) | The pending driver's image could not be pulled. Event reads were denied. Check the image reference and registry access before deciding why. |
| [D](D.json) | The driver container failed. The simulated exit code was 137 with reason `Error`. Neither the code alone nor this report establishes OOM. Check termination evidence. |
| [E](E.json) | The driver succeeded. Check the output commit and cleanup retry policy before risking another write. |
| [F](F.json) | The driver identity changed. Stop the lookup and find retained evidence for the original UID. |
| [G](G.json) | The driver could not be found. Check a retained report or matching history before inferring an outcome. |
| [H](H.json) | Observation timed out. Recheck the same run if authorized. Its state and output remain unknown. |
| [I](I.json) | The executor OOM was in a previous attempt. Check restart history while the driver is still running. |
| [J](J.json) | Both pods failed. Investigate driver memory and the executor's generic termination separately. |
| [K](K.json) | Both pods failed. Investigate executor memory and the driver's generic termination separately. |
| [summary](summary.json) | This 0.14 redacted summary fits both A and B. Ask for role-aware evidence before attributing the OOM. |

[The example job](job.yaml) is for offline planning only. With four cores and
5,120 MiB allowed, the base plan requests three cores and 4,608 MiB. The
`more-overhead` profile adds 512 MiB on each of two executors, taking the total
to 5,632 MiB and exceeding the budget by 512 MiB. Neither plan establishes
cluster admission or actual usage.
