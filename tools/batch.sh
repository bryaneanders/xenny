#!/usr/bin/env bash
# Runs one batch of a pipeline: a Job that brings its own Kafka, registry and Connect, pushes the
# files through the pipeline's stages into the lake, and exits. See docs/running.md.
#
# Usage: tools/batch.sh <pipeline> [path] [helm options]
#   path  a file or folder in the landing bucket; "" or nothing for everything in landing/<pipeline>/
set -euo pipefail
cd "$(dirname "$0")/.."

name=${1:?usage: tools/batch.sh <pipeline> [path] [helm options]}
run=$(date +%m%d-%H%M%S)
job="$name-batch-$run"
# The Connect image CI last deployed. It is also the batch's Kafka.
connect=$(grep -o 'ghcr.io/[^ ]*/xenny-connect:[^ ]*' platform/connect/connect.yaml)

helm dependency build "pipelines/$name" >/dev/null
helm template "pipeline-$name" "pipelines/$name" --set pipeline.batch.run="$run" \
  --set pipeline.batch.connectImage="$connect" --set-string pipeline.batch.path="${2:-}" "${@:3}" |
  kubectl create -f -
echo "Follow a step with: kubectl -n pipelines logs -f job/$job -c <topics|ingest|clean|finish>"

until [[ $(kubectl -n pipelines get job "$job" -o jsonpath='{.status.conditions[*].type}') =~ Complete|Failed ]]; do
  sleep 5
done
# How each step ended. Kafka, the registry and Connect are left out: they are stopped with the pod.
kubectl -n pipelines get pod -l job-name="$job" -o jsonpath='{range .items[*].status.initContainerStatuses[*]}{.name}{"\t"}{.state.terminated.reason}{"\n"}{end}{range .items[*].status.containerStatuses[*]}{.name}{"\t"}{.state.terminated.reason}{"\n"}{end}' |
  grep -vE '^(kafka|registry|connect)\b'
kubectl -n pipelines wait --for=condition=complete --timeout=0 "job/$job"
