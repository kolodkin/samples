EuroSAT Scenes on k3s
---

Trains a land-cover classifier on [EuroSAT](https://huggingface.co/datasets/blanchon/EuroSAT_RGB) and runs it over whole Sentinel-2 scenes, on Kubernetes: on a running single-node k3s (`claudeai/run.sh --k3s` starts one in the Claude Code web container), the script installs the official aaiclick Helm chart (`oci://ghcr.io/kolodkin/charts/aaiclick`, in-cluster ClickHouse + PostgreSQL) and a task image built from this folder, then runs the job so every task is a Pod. The training phase CLIP-embeds `train_per_class` train-split and `eval_per_class` validation and test tiles per class in `chunks` parallel Pods, picks the logistic-regression `C` on validation macro-F1 and reports accuracy, precision, recall and F1 per split; the inference phase fetches the least cloudy scenes from Earth Search, reads `infer_tiles` 64×64 tiles straight from their COGs in `chunks` parallel Pods, and checks the predictions against ESA WorldCover. The job's last task renders everything into one self-contained page, with a land-cover map and four example tiles per predicted class, which the script copies to `out/report.html`. Linux, as root; `"all"` works for `train_per_class`, `eval_per_class` and `infer_tiles`. See SPEC.md for design notes.

```bash
sudo ./eurosat-scenes.sh

# Bigger: every training tile, every tile of two scenes, 8 chunks
sudo ./eurosat-scenes.sh --set train_per_class=all --set infer_tiles=all --set scenes=2 --set chunks=8

# A pinned aaiclick release (0.0.34 or later) instead of the latest
sudo AAICLICK_VERSION=0.0.34 ./eurosat-scenes.sh
```
