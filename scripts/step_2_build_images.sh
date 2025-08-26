#!/bin/bash

# Exit immediately if a command exits with a non-zero status.
set -e

# Get the directory of the script
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

echo "Building edge-app Docker image..."
docker build -t edge-app:latest "$PROJECT_ROOT/app/edge_app"

echo "Building central-app Docker image..."
docker build -t central-app:latest "$PROJECT_ROOT/app/central_app"

echo "Docker images built successfully." 