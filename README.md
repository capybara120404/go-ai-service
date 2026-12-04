# go-ai-service

Потоковый сервис метрик на Go: rolling average (окно 50), z-score (2σ),
кэш Redis, Prometheus-метрики, Kubernetes + HPA.

## Локальный запуск

docker run -d --name redis -p 127.0.0.1:6379:6379 redis:7-alpine
go mod tidy
go test ./internal/analytics/ -v
go run ./cmd/server

## API

curl -s localhost:8080/health
curl -s -X POST localhost:8080/ingest -H 'Content-Type: application/json' -d '{"timestamp":0,"cpu":35,"rps":120}'
curl -s localhost:8080/analyze
curl -s localhost:8080/metrics

## Kubernetes (Minikube)

docker build -t go-ai-service:v1 .
minikube start --cpus=4 --memory=6g
minikube addons enable ingress metrics-server
minikube image load go-ai-service:v1
kubectl apply -f k8s/
echo "$(minikube ip) go-ai.local" | sudo tee -a /etc/hosts

## Мониторинг

helm install monitoring prometheus-community/kube-prometheus-stack -n monitoring --create-namespace
kubectl apply -f monitoring/servicemonitor.yaml -f monitoring/anomaly-rule.yaml

## Нагрузочные тесты

hey -z 5m -c 25 -q 20 -m POST -T application/json -d '{"cpu":35,"rps":120}' http://go-ai.local/ingest
hey -z 5m -c 50 -q 20 -m POST -T application/json -d '{"cpu":35,"rps":120}' http://go-ai.local/ingest
hey -z 3m -c 100 -m POST -T application/json -d '{"cpu":35,"rps":120}' http://go-ai.local/ingest
