ARG SPARK_IMAGE=apache/spark:4.3.0-scala2.13-java21-python3-ubuntu
FROM ${SPARK_IMAGE}
ENV PYTHONPATH=/opt/spark/work-dir/starters
COPY examples/starters/retrieval/job.py /opt/spark/work-dir/starters/retrieval/job.py
COPY examples/starters/ai/job.py examples/starters/ai/inventory.json /opt/spark/work-dir/starters/ai/
COPY examples/starters/ai/traces.json examples/starters/ai/references.json /opt/spark/work-dir/starters/ai/
COPY examples/starters/ai/previous/documents.json examples/starters/ai/previous/manifest.json /opt/spark/work-dir/starters/ai/previous/
COPY examples/starters/ai/current/documents.json examples/starters/ai/current/manifest.json /opt/spark/work-dir/starters/ai/current/
