# syntax=docker/dockerfile:1
# Task image: every task Pod of the eurosat_scenes job runs in it.
FROM ghcr.io/kolodkin/aaiclick:v0.0.34

USER root
# rasterio's bundled GDAL links libexpat, which the slim base image lacks.
RUN apt-get update && apt-get install -y --no-install-recommends libexpat1 && rm -rf /var/lib/apt/lists/*
# CPU-only torch keeps the image a few hundred MB instead of multi-GB CUDA wheels.
# Behind a TLS-inspecting proxy, eurosat-scenes.sh passes $SSL_CERT_FILE as build secret "ca".
RUN --mount=type=secret,id=ca,target=/etc/ssl/certs/ca-certificates.crt,required=false \
    pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu "torch>=2.1.0" \
 && pip install --no-cache-dir "transformers>=4.40" "scikit-learn>=1.10" "rasterio>=1.3" "pillow>=10.0" "jinja2>=3.1" "markdown>=3.5"
USER aaiclick

COPY --chown=aaiclick eurosat_scenes /home/aaiclick/app/eurosat_scenes
ENV PYTHONPATH=/home/aaiclick/app
