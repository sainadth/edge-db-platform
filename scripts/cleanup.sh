#!/bin/bash

# Exit immediately if a command exits with a non-zero status.
set -e

# Get the directory of the script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

echo "WARNING: This will delete all deployments, services, configmaps, RBAC rules, and persistent volume claims defined in the kubernetes/ directory."
echo "This includes data stored in TimescaleDB, RabbitMQ, SQLite, and Grafana."
read -p "Are you sure you want to continue? (y/N) " -n 1 -r
echo # Move to a new line

if [[ $REPLY =~ ^[Yy]$ ]]
then
    echo "Deleting Kubernetes resources..."
    kubectl delete -f "$PROJECT_ROOT/kubernetes/" -R --ignore-not-found=true
    echo "Cleanup complete."
else
    echo "Cleanup aborted."
fi 