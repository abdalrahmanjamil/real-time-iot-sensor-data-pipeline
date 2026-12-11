ARG SUPERSET_BASE_IMAGE=apachesuperset.docker.scarf.sh/apache/superset:latest-dev
FROM ${SUPERSET_BASE_IMAGE}

USER root
RUN /app/.venv/bin/python -m pip install --no-cache-dir duckdb-engine pymssql
USER superset