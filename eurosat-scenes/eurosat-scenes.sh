#!/usr/bin/env bash
# EuroSAT Scenes — Kubernetes mode: the official aaiclick Helm chart with
# in-cluster ClickHouse + PostgreSQL on a running single-node k3s, every task a
# Pod running the image built from ./Dockerfile. Needs kubectl, helm and docker;
# run as root (k3s ctr). Start k3s first: claudeai/run.sh --k3s in the Claude Code
# web container, the "Install k3s" step of .github/workflows/eurosat-scenes.yml elsewhere.
#
# Writes out/report.html, rendered by the job's last task: training metrics, scene
# class share, the WorldCover check, a land-cover map and example tiles.
#
# Usage: sudo [AAICLICK_VERSION=0.0.34] ./eurosat-scenes.sh [--set KEY=VALUE ...]
#   e.g. sudo ./eurosat-scenes.sh --set infer_tiles=all --set scenes=2
set -euo pipefail
cd "$(dirname "$0")"

CHART=oci://ghcr.io/kolodkin/charts/aaiclick
# The latest aaiclick release unless AAICLICK_VERSION pins one (0.0.34 or later):
# chart, server, worker and task image base all use this version.
VERSION=$(helm show chart "$CHART" ${AAICLICK_VERSION:+--version "$AAICLICK_VERSION"} | awk '/^version:/{print $2}')
echo "aaiclick $VERSION"
IMAGE=eurosat-scenes:local
export KUBECONFIG="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"

kubectl get nodes >/dev/null 2>&1 || { echo "No k3s cluster at $KUBECONFIG: start k3s first (see the header)" >&2; exit 1; }

# k3s's containerd has its own image store: build with docker, then import.
docker build ${SSL_CERT_FILE:+--secret "id=ca,src=$SSL_CERT_FILE"} --build-arg "AAICLICK_VERSION=$VERSION" -t "$IMAGE" .
docker save "$IMAGE" | k3s ctr images import -

# local-path storage is single-node, hence ReadWriteOnce for the cache volume.
helm upgrade --install aaiclick "$CHART" --version "$VERSION" \
  --set devDependencies.enabled=true \
  --set cache.enabled=true \
  --set "cache.accessModes={ReadWriteOnce}" \
  --wait --timeout 15m
# Task Pods request 1 CPU each, so chunks beyond the node's cores wait Pending
# for a whole round; the default 900s Pending timeout would fail them.
kubectl set env deploy/aaiclick-worker AAICLICK_K8S_PENDING_TIMEOUT=7200
kubectl rollout status deploy/aaiclick-worker --timeout=5m

aaiclick() { kubectl exec deploy/aaiclick-server -- python -m aaiclick "$@"; }
aaiclick register-job eurosat_scenes.eurosat_scenes_pipeline --name eurosat_scenes --image "$IMAGE" --replace
aaiclick run-job eurosat_scenes --progress --timeout 7200 "$@"

mkdir -p out
aaiclick data export report_html --scope job:eurosat_scenes > out/report.html
echo "$PWD/out/report.html"
