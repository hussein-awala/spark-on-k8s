# Build from integrations/gateway. Keep the interpreter identical in both stages.
FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS python
FROM ghcr.io/astral-sh/uv:0.13.7@sha256:96f40d3904aad8d0bd010539001d36c8e2188b981e1334471a90c4a1d93bb490 AS uv

FROM python AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never UV_NO_CACHE=1
WORKDIR /build
COPY pyproject.toml uv.lock README.md LICENSE ./
# pyspark-client ships as a source archive. Pin its isolated build backend too.
RUN echo 'setuptools==84.2.1 --hash=sha256:ca140b45d5325a9478f880e351484f62fef15f336462e449ca0c03c873d589c2' > build-constraints.txt \
    && uv export --locked --no-default-groups --no-emit-project -o requirements.txt --quiet \
    && uv venv /opt/gateway \
    && uv pip install --python /opt/gateway/bin/python -r requirements.txt --require-hashes \
        --build-constraints build-constraints.txt --require-build-hashes
COPY src/ src/
RUN uv build --offline --wheel \
    && uv pip install --python /opt/gateway/bin/python --no-deps --no-index dist/*.whl \
    && uv pip check --python /opt/gateway/bin/python

FROM python AS runtime
# Keep the environment root-owned. PySpark derives a default user via getpwuid().
RUN groupadd --gid 10001 gateway \
    && useradd --uid 10001 --gid 10001 --no-log-init --no-create-home --home-dir /tmp \
        --shell /usr/sbin/nologin gateway
COPY --from=build /opt/gateway /opt/gateway
ENV PATH="/opt/gateway/bin:${PATH}" HOME=/tmp PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001:10001
RUN spark-on-k8s-gateway --help >/dev/null
# Use a script for this check. PySpark 4.3 treats python -c as a doctest run.
RUN python -P - <<'PYTHON'
from importlib.resources import files
from pyspark.sql.connect.proto.base_pb2_grpc import SparkConnectServiceStub
from pyspark.sql.connect.session import SparkSession

package = files("spark_on_k8s_gateway")
assert (package / "registry.sql").is_file()
assert (package / "dispatch.sql").is_file()
static = package / "static"
index = (static / "index.html").read_text()
for extension in ("js", "css"):
    assert any(p.name.endswith("." + extension) and p.name in index for p in static.iterdir())
PYTHON
EXPOSE 8443 15002
ENTRYPOINT ["spark-on-k8s-gateway"]
