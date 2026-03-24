# AI Evaluation and MLOps Pipeline

This repository contains a full-stack AI Observability and Evaluation pipeline orchestrated on Kubernetes. It uses an event-driven architecture to analyze agent logs, perform LLM-based logic evaluation, and visualize system health in real-time.

## System Architecture

The system is designed for high scalability and decoupling, utilizing an Event Streaming highway to manage data flow between services.

### Key Components

* **Event Streaming Highway**: Powered by Redpanda (Kafka), managing the `agent-logs` and `eval-results` topics.

* **Senior Critic Worker**: A containerized Python service that consumes logs, performs evaluations using an LLM, and exports Prometheus metrics.

* **LLM Inference Server**: Leverages the Gemma-3 model (via Ollama/vLLM) to act as a strict logic evaluator for agent reasonings.

* **Observability Suite**: Uses Prometheus to scrape custom metrics from the worker and Grafana to visualize the AI's success rate and performance.

## Technology Stack

* **Orchestration**: Kubernetes (Minikube)

* **Streaming**: Confluent Kafka / Redpanda

* **Inference**: Ollama (Gemma-3 model)

* **Language**: Python 3.12

* **Monitoring**: Prometheus and Grafana

## AI Observability in Action

The system tracks every evaluation in real-time. By exporting custom metrics directly from the Python worker, we calculate a live AI Success Rate based on the logic outcomes provided by the LLM.

### Metrics Details

* **Metric Tracked**: `critic_evaluations_total`

* **Success Rate Formula**: `sum(critic_evaluations_total{status="PASS"}) / sum(critic_evaluations_total) * 100`

The dashboard provides immediate feedback on model performance, allowing for rapid iteration on prompts and model parameters.

## Getting Started

1. **Start Minikube**: Run `minikube start` to initialize the local cluster.

2. **Deploy Infrastructure**: Apply the Kafka and vLLM mock deployments using `kubectl apply -f kafka-mock.yaml` and `kubectl apply -f vllm-mock.yaml`.

3. **Build and Deploy Agent**: Execute the `./deploy.sh` script to build the Docker image and update the Kubernetes deployment.

4. **Configure Monitoring**: Apply the service and monitor configurations using `kubectl apply -f critic-service.yaml` and `kubectl apply -f critic-monitor.yaml`.

5. **Access Grafana**: Expose the Grafana service using `minikube service control-room-grafana -n monitoring`.