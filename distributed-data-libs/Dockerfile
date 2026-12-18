# syntax=docker/dockerfile:1
# One image per role (build arg ROLE): the framework runners aaiclick, dask and
# spark (dask also serves as scheduler and worker), and the orchestrator that
# generates the data and renders the report.
# The newest Python aaiclick supports; spark overrides it (pyspark 3.5 needs NumPy 1.x, which stops at 3.12).
ARG PYTHON=3.14
FROM python:${PYTHON}-slim
ARG ROLE

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:0.11.30 /uv /usr/local/bin/uv
# The role's dependency group from the project's lockfile, synced into the image's Python.
# Behind a TLS-inspecting proxy, build secret "ca" holds $SSL_CERT_FILE (empty otherwise).
RUN --mount=type=secret,id=ca,target=/run/secrets/ca,required=false \
    --mount=type=bind,source=pyproject.toml,target=/tmp/project/pyproject.toml \
    --mount=type=bind,source=uv.lock,target=/tmp/project/uv.lock \
    cd /tmp/project && if [ -s /run/secrets/ca ]; then export SSL_CERT_FILE=/run/secrets/ca; fi && \
    UV_PROJECT_ENVIRONMENT=/usr/local uv sync --frozen --only-group "$ROLE" --inexact --no-cache

COPY distributed_data_libs ./distributed_data_libs

ENV PYTHONPATH=/app
ENV FRAMEWORK=$ROLE
