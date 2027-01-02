ARG SPARK_IMAGE
FROM ${SPARK_IMAGE}
COPY tests/integration/spark/runtime_job.py /opt/spark/work-dir/runtime_job.py
# Native cluster-mode Spark copies local JARs into its working directory.
# Keep the immutable source elsewhere so the copy cannot replace its own input.
COPY tests/integration/spark/target/integration.jar /opt/spark/fixtures/integration.jar
COPY examples/starters/etl/job.py examples/starters/etl/orders.json /opt/spark/work-dir/starters/etl/
COPY examples/starters/lakehouse/job.py examples/starters/lakehouse/initial.json examples/starters/lakehouse/updates.json /opt/spark/work-dir/starters/lakehouse/
COPY tests/integration/starters/check.py /opt/spark/work-dir/check_starters.py
