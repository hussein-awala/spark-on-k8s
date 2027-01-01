# Airflow lifecycle tests on Kubernetes

This suite installs the built wheel in a dedicated Airflow image and runs that
image as a Kubernetes pod with an in-cluster service account. It uses Airflow's
`DAG.test()` engine and its real metadata database, XCom, task execution, inline
trigger runner and deferred-task resumption. Spark drivers and executors run as
separate real Kubernetes pods. No Kubernetes or trigger calls are mocked.

Each case checks that the driver carries the task-key label matching its ownership
annotation. The suite exercises retries inside `DAG.test()`. It does not cover a
deployed scheduler detecting a dead executor worker, recovery from loss of the
Airflow pod, or a separate triggerer process.

The workflow runs Airflow 2.11.2 and 3.4.1 on Python 3.12 against one representative
Spark 4.0.5 image. Existing Spark compatibility CI owns the broader Spark matrix.
Each Airflow version runs nine cases. The first six cover successful Spark execution, deliberate
application failure after actual executor work, and an unschedulable startup
timeout, each with synchronous and deferrable execution. The startup-timeout
cases require a real Pending/Unschedulable pod and operator cleanup even when
`on_finish_action="keep"`. Deferred cases must execute and resume the real trigger.
Failure and timeout cases must log the operator's failure postmortem: the failures
a driver log tail, the timeouts an `unschedulable` finding read before deletion.
Successful cases must not log one.
For each failure and timeout, an opt-in callback must also save one incident
in a private temporary directory before the evidence is lost. The harness
checks the owning task key, attempt, driver UID, outcome and observed phase
after the DAG finishes, including after timeout cleanup. The success cases
must produce no incidents.

The separate installed-wheel test `tests/airflow/incident_dag.py` runs in a
disposable Airflow home with simulated Spark operations. It checks a successful
`no_wait` task and two distinct attempts after cleanup fails on Spark success.

Two cases exercise dynamically mapped tasks. `mapped-deferred` resumes both
mapped instances. In `mapped-reattach`, index 1 raises an exception after
submitting and writing XCom. Airflow clears the XCom, and the retry must adopt
that index's driver by its task-key label.

In `worker-reattach`, the first attempt starts a separate Python process with
the task's identity. It runs the installed operator's submission code, reads
the driver UID from Kubernetes, writes it to a temporary file and kills itself
with `SIGKILL` before the operator can persist a driver XCom. The supervising
task waits up to 90 seconds and reports the loss to Airflow. Only the harness
uses the file. The retry has to find the driver by label. The result must show
`submission_worker_signal` of `SIGKILL`, `task_try_number` of 2 and identical
`submitted_driver_uid` and `driver_uid`. The observer must see just that UID,
the Spark job must complete real executor work and the harness checks garbage
collection for up to 90 seconds after deleting the retained driver.

The successful and deliberately failing applications also check environment
variables inside the driver and executor Python workers. `spark.kubernetes.driverEnv.*`
sets driver-only values, including an empty string and a numeric value converted to
text. `spark.executorEnv.*` sets a different executor value for the same name, and
driver-only values must remain absent from executors. Pod specifications are checked
against the runtime evidence; startup-timeout cases check only the driver Pod
specification because their application never starts. These results are retained
in each case's evidence alongside the execution and cleanup checks.

`.github/workflows/airflow-kubernetes.yml` contains the complete setup. The host
runner accepts only a disposable kind context, creates a unique namespace, saves
per-case results plus logs and Kubernetes evidence, and removes its namespace.
The workflow always deletes its kind cluster. It never connects to a production
cluster. On a workstation, start a Docker daemon before running the same steps.

The example namespace grants the runner and Spark driver the standard `edit`
role for this disposable test only. It is not a production RBAC recommendation.
