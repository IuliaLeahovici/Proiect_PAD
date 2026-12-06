#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")/.."
# Docker Desktop shares the local containerd image store in this installation.
# For another cluster, push to its trusted registry and replace the manifest image.
docker build -t pad-food-api:3.0.2 .
kubectl apply -f k8s/deployment.yaml
for name in api1 api2 api3 gateway; do
  kubectl rollout status deployment/"$name" -n pad-food --timeout=180s
done
printf 'Acces local: kubectl port-forward -n pad-food service/gateway 8006:8000\n'
