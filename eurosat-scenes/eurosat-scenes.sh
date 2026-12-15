#!/usr/bin/env bash
# EuroSAT Scenes — Kubernetes mode: k3s on this host, the official aaiclick Helm
# chart with in-cluster ClickHouse + PostgreSQL, every task a Pod running the
# image built from ./Dockerfile. Linux, run as root.
#
# Writes out/report.html, rendered by the job's last task: training metrics, scene
# class share, the WorldCover check, a land-cover map and example tiles. The cluster stays up afterwards
# (k3s-uninstall.sh removes it).
#
# Usage: sudo ./eurosat-scenes.sh [--set KEY=VALUE ...]
#   e.g. sudo ./eurosat-scenes.sh --set infer_tiles=all --set scenes=2
set -euo pipefail
cd "$(dirname "$0")"

CHART=oci://ghcr.io/kolodkin/charts/aaiclick
CHART_VERSION=0.0.33
IMAGE=eurosat-scenes:local
export KUBECONFIG="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"

if ! kubectl get nodes >/dev/null 2>&1; then
  curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="--disable traefik" K3S_KUBECONFIG_MODE=644 sh -
  timeout 180 bash -c 'until kubectl get node -o name | grep -q . && kubectl -n kube-system get deploy/coredns >/dev/null 2>&1; do sleep 2; done'
fi
command -v helm >/dev/null || curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash

# k3s's containerd has its own image store: build with docker, then import.
docker build ${SSL_CERT_FILE:+--secret "id=ca,src=$SSL_CERT_FILE"} -t "$IMAGE" .
docker save "$IMAGE" | k3s ctr images import -

# local-path storage is single-node, hence ReadWriteOnce for the cache volume.
helm upgrade --install aaiclick "$CHART" --version "$CHART_VERSION" \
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

# The page is the one cell of the job-scoped report_html; the CLI prints it as
# quoted CSV, so strip the header and the quoting.
# shortcut: CSV round trip, until aaiclick has a raw export (data export ... > out/report.html).
mkdir -p out
aaiclick data query report_html --scope job:eurosat_scenes --csv \
  | python3 -c 'import csv, sys; csv.field_size_limit(sys.maxsize); r = csv.reader(sys.stdin); next(r); sys.stdout.write(next(r)[0])' \
  > out/report.html
echo "$PWD/out/report.html"
