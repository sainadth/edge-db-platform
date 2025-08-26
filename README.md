# Edge-DB Platform Simulation

## Overview

This project simulates a containerized database platform for edge deployments using Kubernetes (k3d). It demonstrates a scenario where edge devices collect sensor data, store it locally in SQLite, and forward it reliably via RabbitMQ to a central server running TimescaleDB for aggregation and analysis. The platform includes monitoring components like Prometheus and Grafana.

## Prerequisites

*   Docker Desktop (or Docker Engine + CLI)
*   `kubectl` command-line tool
*   `k3d` (v5.x or later recommended) - For creating the local Kubernetes cluster.

## Setup

1.  **Start Docker:**
    Ensure Docker Desktop (or Docker Engine) is running.

2.  **Create k3d Cluster:**
    create this by running:
    ```bash
    step_1_setup_environment.sh
    ```
3.  **Verify Cluster:**
    ```bash
    kubectl get nodes -o wide --show-labels
    ```
    *(You should see one server node with label `node-role=central` and one agent node with `node-role=edge`)*

## Building Container Images

The custom applications need to be built into Docker images.

1.  **Build Everything:**
    ```bash
    step_2_build_images.sh    
    ```

## Deployment

Apply all Kubernetes manifests located in the `kubernetes/` directory. This sets up the databases, message queue, applications, monitoring stack, and necessary services/volumes. **Deployments include resource requests and limits for better stability.**

```bash
step_3_deploy.sh
```
Test the deployement using the following commands
* to get all nodes
    ``bash
    kubectl get nodes
    ```
* To  get all pods
    ```bash
    kubectl get pods -o wide
    ```
* Get more granular information on everything
    ```bash
    kubectl get all
    ```

## Accessing Services

Use `kubectl port-forward` to access the UIs of various services from your local machine. Run each command in a separate terminal.

*   **RabbitMQ Management UI:**
    ```bash
    kubectl port-forward service/rabbitmq-service 15672:15672
    ```
    Access: `http://localhost:15672` (Default login: guest/guest)

*   **Prometheus UI:**
    ```bash
    kubectl port-forward service/prometheus-service 9090:9090
    ```
    Access: `http://localhost:9090`

*   **Grafana UI:**
    ```bash
    kubectl port-forward service/grafana-service 3000:3000
    ```
    Access: `http://localhost:3000` (Default login: admin/admin)

*   Check Edge App logs for data generation/publishing:
    ```bash
    # Get the latest sqlite-app pod name first
    SQLITE_POD=$(kubectl get pods -l app=edge-app -o jsonpath='{.items[0].metadata.name}')
    echo "Watching logs for $SQLITE_POD..."
    kubectl logs $SQLITE_POD -f | cat
    ```
*   Check Central App logs for consumption/DB writing:
    ```bash
    # Get the latest central-app pod name first
    CENTRAL_POD=$(kubectl get pods -l app=central-app -o jsonpath='{.items[0].metadata.name}')
    echo "Watching logs for $CENTRAL_POD..."
    kubectl logs $CENTRAL_POD -f | cat
    ```
* Check Rabbit MQ logs:
    ```bash
     kubectl logs -l app=rabbitmq -f --tail=50
     ```
* Check last 10 items in timescale db:
    ```bash
        kubectl exec $TS_POD -- bash -c "export PGPASSWORD=password && psql -U postgres -d postgres -c \"SELECT * FROM edge_sensor_data ORDER BY time DESC LIMIT 10;\"" | cat
        ```
* Check last 10 items in sqlite db:
    ```bash
    kubectl exec $EDGE_POD -- python -c "import sqlite3; conn = sqlite3.connect('/data/edge.db'); cursor = conn.cursor(); cursor.execute('SELECT * FROM sensor_data ORDER BY id DESC LIMIT 10;'); rows = cursor.fetchall(); conn.close(); [print(row) for row in rows]" | cat
    ```
* Check for messages that are still not acknowledged:
    ```bash
    kubectl exec $MQ_POD -- rabbitmqadmin -u guest -p guest list queues name messages_ready messages_unacknowledged | cat
    ```

## Monitoring

*   **Prometheus:** Collects metrics from applications (via annotations), databases (RabbitMQ exporter), and Kubernetes infrastructure (Node Exporter, Kube State Metrics). Use the Prometheus UI (see above) to explore metrics and check alert status.
*   **Grafana:** Provides visualization dashboards. Connect Grafana to the Prometheus data source (`http://prometheus-service:9090`) and import/create dashboards to view metrics graphically.


## Testing

*   Basic data flow can be observed via pod logs (`kubectl logs <pod-name>`).
