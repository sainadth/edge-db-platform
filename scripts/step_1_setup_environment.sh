#!/bin/bash

# Exit immediately if a command exits with a non-zero status.
set -e

CLUSTER_NAME="edge-platform"
EDGE_APP_IMAGE="edge-app:latest"
CENTRAL_APP_IMAGE="central-app:latest"

# Get the directory of the script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

echo "### Starting Full Environment Setup for $CLUSTER_NAME ###"

# --- 1. Handle Existing Cluster (Deletion) ---
if k3d cluster list | grep -q "^${CLUSTER_NAME}"; then
  read -p "Cluster '$CLUSTER_NAME' already exists. Delete and recreate? (y/N) " -n 1 -r
  echo # Move to a new line
  if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "Deleting existing cluster '$CLUSTER_NAME'..."
    k3d cluster delete "$CLUSTER_NAME"
    echo "Cluster deleted."
  else
    echo "Skipping cluster deletion. Attempting to use existing cluster."
  fi
fi

# --- 2. Create Cluster (if it doesn't exist) ---
if ! k3d cluster list | grep -q "^${CLUSTER_NAME}"; then
  echo "Creating k3d cluster '$CLUSTER_NAME'..."
  k3d cluster create "$CLUSTER_NAME" --servers 1 --agents 1 \
    --k3s-arg "--disable=traefik@server:0" \
    --port '8080:80@loadbalancer' \
    --port '9090:9090@loadbalancer' \
    --port '3000:3000@loadbalancer' \
    --port '15672:15672@loadbalancer' \
    --k3s-arg "--node-label=node-role=central@server:0" \
    --k3s-arg "--node-label=node-role=edge@agent:0"
  echo "Cluster '$CLUSTER_NAME' created."
else
    echo "Using existing cluster '$CLUSTER_NAME'."
fi
# delay to ensure cluster context is ready
sleep 5

# --- 3. Build Docker Images ---
echo "Building local Docker images..."
docker build -t "$EDGE_APP_IMAGE" "$PROJECT_ROOT/app/edge_app"
docker build -t "$CENTRAL_APP_IMAGE" "$PROJECT_ROOT/app/central_app"
echo "Docker images built."

# --- 4. Import Images into k3d ---
echo "Importing images into k3d cluster '$CLUSTER_NAME'..."
k3d image import "$EDGE_APP_IMAGE" -c "$CLUSTER_NAME"
k3d image import "$CENTRAL_APP_IMAGE" -c "$CLUSTER_NAME"
echo "Images imported."

# --- 5. Deploy Kubernetes Manifests ---
echo "Applying Kubernetes manifests..."
kubectl apply -f "$PROJECT_ROOT/kubernetes/" -R
echo "Kubernetes deployment applied."

echo "### Environment Setup Complete ###"
echo "Wait a few minutes for all pods to stabilize."
echo "Use 'kubectl get pods -o wide' to check status."
echo "Use port-forward commands from README.md to access UIs." 