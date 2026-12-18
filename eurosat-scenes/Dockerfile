# syntax=docker/dockerfile:1
# Task image: every task Pod of the eurosat_scenes job runs in it.
ARG AAICLICK_VERSION
FROM ghcr.io/kolodkin/aaiclick:v${AAICLICK_VERSION}

USER root
# rasterio's bundled GDAL links libexpat, which the slim base image lacks.
RUN apt-get update && apt-get install -y --no-install-recommends libexpat1 && rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.11.30 /uv /usr/local/bin/uv
# The project's own dependencies from its lockfile, synced into the base image's Python: pinned
# versions, CPU-only torch from pyproject's index. --no-default-groups leaves out the aaiclick group,
# so the base image's aaiclick (the chart's version) stays; --inexact keeps the rest of the base image.
# Behind a TLS-inspecting proxy, eurosat-scenes.sh passes $SSL_CERT_FILE as build secret "ca".
RUN --mount=type=secret,id=ca,target=/etc/ssl/certs/ca-certificates.crt,required=false \
    --mount=type=bind,source=pyproject.toml,target=/tmp/project/pyproject.toml \
    --mount=type=bind,source=uv.lock,target=/tmp/project/uv.lock \
    cd /tmp/project && SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt UV_PROJECT_ENVIRONMENT=/usr/local \
    uv sync --frozen --no-default-groups --no-install-project --inexact --no-cache
USER aaiclick

COPY --chown=aaiclick eurosat_scenes /home/aaiclick/app/eurosat_scenes
ENV PYTHONPATH=/home/aaiclick/app
