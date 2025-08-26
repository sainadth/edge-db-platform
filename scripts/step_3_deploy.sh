#!/bin/bash

# Exit immediately if a command exits with a non-zero status.
set -e

# Get the directory of the script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

echo "Applying Kubernetes manifests..."
kubectl apply -f "$PROJECT_ROOT/kubernetes/" -R

echo "Kubernetes deployment complete." 