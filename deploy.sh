#!/bin/bash
# 1. Generate a unique version number based on the time
VERSION=$(date +%s)

echo "Building Critic Version: v$VERSION..."

# 2. Point to Minikube's Docker brain
eval $(minikube docker-env)

# 3. Build the fresh image
docker build -t senior-critic:v$VERSION .

# 4. Use 'sed' to update the version in your YAML automatically
sed -i '' "s|image: senior-critic:.*|image: senior-critic:v$VERSION|g" critic-deployment.yaml

echo "Pushing to Kubernetes..."
kubectl apply -f critic-deployment.yaml

echo "Success! Watching live logs..."
kubectl logs -f deployment/senior-critic