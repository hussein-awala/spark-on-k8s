ARG SPARK_IMAGE=apache/spark:4.3.0-scala2.13-java21-python3-ubuntu
FROM ${SPARK_IMAGE}
COPY examples/starters/retrieval/job.py examples/starters/retrieval/inventory.json /opt/spark/work-dir/starters/retrieval/
COPY examples/starters/retrieval/previous/documents.json examples/starters/retrieval/previous/manifest.json /opt/spark/work-dir/starters/retrieval/previous/
COPY examples/starters/retrieval/current/documents.json examples/starters/retrieval/current/manifest.json /opt/spark/work-dir/starters/retrieval/current/
