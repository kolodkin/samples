#!/usr/bin/env bash
# EuroSAT Scenes — Kubernetes mode: k3s on this host, the official aaiclick Helm
# chart with in-cluster ClickHouse + PostgreSQL, every task a Pod running the
# image built from ./Dockerfile. Linux, run as root.
#
# Writes out/report.html: training metrics, scene class share, the WorldCover
# check, a land-cover map and example tiles. The cluster stays up afterwards
# (k3s-uninstall.sh removes it).
#
# Usage: sudo ./eurosat-scenes.sh [--set KEY=VALUE ...]
#   e.g. sudo ./eurosat-scenes.sh --set infer_tiles=all --set scenes=2
set -euo pipefail
cd "$(dirname "$0")"
PYTHON="${PYTHON:-uv run python}"

CHART=oci://ghcr.io/kolodkin/charts/aaiclick
CHART_VERSION=0.0.33
IMAGE=eurosat-scenes:local
export KUBECONFIG="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"

# The report is rendered on this host at the end: fail now, not after the job, if uv is missing.
command -v "${PYTHON%% *}" >/dev/null || { echo "${PYTHON%% *} not on PATH: run as sudo -E env \"PATH=\$PATH\" $0" >&2; exit 1; }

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

# Page each job-scoped Object out as CSV (the CLI serves at most 1,000 rows a call);
# a fixed order keeps the pages disjoint.
mkdir -p out
for spec in training_report:markdown inference_report:markdown scene_map:row,col examples:predicted,confidence:desc; do
  name="${spec%%:*}" order="${spec#*:}"
  offset=0
  : > "out/$name.csv"
  while :; do
    page="$(aaiclick data query "$name" --scope job:eurosat_scenes --csv --order-by "$order" --limit 1000 --offset "$offset")"
    if [ "$offset" -eq 0 ]; then printf '%s\n' "$page" > "out/$name.csv"; else printf '%s\n' "$page" | tail -n +2 >> "out/$name.csv"; fi
    rows="$($PYTHON -c 'import csv, sys; csv.field_size_limit(sys.maxsize); print(sum(1 for _ in csv.reader(sys.stdin)) - 1)' <<< "$page")"
    [ "$rows" -lt 1000 ] && break
    offset=$((offset + 1000))
  done
done

$PYTHON -m eurosat_scenes out
