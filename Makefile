PROFILE         := fraud-lab
NAMESPACE       := kafka
FLINK_NAMESPACE := flink
PORTS_CONTAINER := $(PROFILE)-broker-ports
BROKER          ?= fraud-broker-1
K8S_VERSION     := v1.32.0
STRIMZI_VERSION := 1.4.0
FLINK_OP_VER    := 1.16.1
JAVA17_HOME     := /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home

KUBECTL := kubectl --context $(PROFILE) --namespace $(NAMESPACE)
FLINK_K := kubectl --context $(PROFILE) --namespace $(FLINK_NAMESPACE)
SERVICE := uv run --project services

.PHONY: up cluster strimzi kafka status generate consume describe-topic describe-group kill-broker test stop destroy \
	flink-operator flink-build flink-deploy flink-status flink-ui consume-alerts kill-taskmanager \
	temporal-server temporal-worker alert-bridge decide \
	observability prometheus-ui grafana-ui flink-restart audit

.PHONY: broker-ports stop-broker

up: cluster broker-ports strimzi kafka

# Forwards brokers 1 and 2 to the laptop's loopback interface. A separate
# container is needed because Docker cannot add ports to an existing one.
broker-ports:
	-docker rm -f $(PORTS_CONTAINER)
	docker run -d --name $(PORTS_CONTAINER) --network $(PROFILE) \
		-p 127.0.0.1:30096:30096 -p 127.0.0.1:30097:30097 \
		--entrypoint sh alpine/socat:1.8.0.3 -c \
		'socat TCP-LISTEN:30096,fork,reuseaddr TCP:$(PROFILE):30096 & \
		exec socat TCP-LISTEN:30097,fork,reuseaddr TCP:$(PROFILE):30097'

# --keep-context leaves your current kubectl context alone.
# --ports publishes the Kafka NodePorts on the laptop's loopback interface only.
cluster:
	minikube start --profile $(PROFILE) --driver docker --keep-context \
		--kubernetes-version $(K8S_VERSION) --cpus 4 --memory 8g \
		--ports 127.0.0.1:30094:30094,127.0.0.1:30095:30095

strimzi:
	helm upgrade --install strimzi strimzi-kafka-operator \
		--repo https://strimzi.io/charts/ --version $(STRIMZI_VERSION) \
		--kube-context $(PROFILE) --namespace $(NAMESPACE) --create-namespace \
		--wait --timeout 10m

kafka:
	$(KUBECTL) apply -f infra/kafka
	$(KUBECTL) wait kafka/fraud --for=condition=Ready --timeout=10m
	$(KUBECTL) wait kafkatopic --all --for=condition=Ready --timeout=2m

status:
	$(KUBECTL) get kafka,kafkanodepool,kafkatopic,pods,pvc,services

# Pass options with ARGS, e.g. make generate ARGS="--rate 50"
generate:
	$(SERVICE) generate $(ARGS)

consume:
	$(SERVICE) consume $(ARGS)

describe-topic:
	$(KUBECTL) exec fraud-dual-role-0 -- bin/kafka-topics.sh \
		--bootstrap-server localhost:9092 --describe --topic transactions

describe-group:
	$(KUBECTL) exec fraud-dual-role-0 -- bin/kafka-consumer-groups.sh \
		--bootstrap-server localhost:9092 --describe --group transaction-viewer

# Crashes one broker with SIGKILL, e.g.
# make kill-broker BROKER=fraud-dual-role-0 (also the only controller)
# Deleting the pod is not a crash: Kafka still gets time to hand over leadership.
kill-broker:
	docker exec $(PROFILE) sh -c 'docker kill --signal KILL $$(docker ps --quiet \
		--filter label=io.kubernetes.pod.name=$(BROKER) \
		--filter label=io.kubernetes.container.name=kafka)'

# Stops one broker politely by deleting its pod, for comparison.
stop-broker:
	$(KUBECTL) delete pod $(BROKER)

test:
	$(SERVICE) pytest services/tests
	JAVA_HOME=$(JAVA17_HOME) mvn -f flink-job/pom.xml test

flink-operator:
	helm upgrade --install flink-kubernetes-operator flink-kubernetes-operator \
		--repo https://downloads.apache.org/flink/flink-kubernetes-operator-$(FLINK_OP_VER)/ \
		--version $(FLINK_OP_VER) \
		--kube-context $(PROFILE) --namespace $(FLINK_NAMESPACE) --create-namespace \
		--set webhook.create=false \
		--wait --timeout 10m

flink-build:
	JAVA_HOME=$(JAVA17_HOME) mvn -f flink-job/pom.xml clean package
	eval $$(minikube -p $(PROFILE) docker-env) && docker build --no-cache -t fraud-lab/flink-job:latest flink-job

flink-deploy:
	$(FLINK_K) apply -f infra/flink/deployment.yaml

# Picks up a rebuilt image. The tag never changes, so apply alone sees no change.
flink-restart:
	$(FLINK_K) patch flinkdeployment fraud-detector --type merge \
		--patch "{\"spec\":{\"restartNonce\":$$(date +%s)}}"

# Reports lost, unexpected and duplicate events across the whole pipeline.
audit:
	$(SERVICE) audit

flink-status:
	$(FLINK_K) get flinkdeployment,pods,pvc

flink-ui:
	@echo "Opening Flink Web UI at http://127.0.0.1:8081 (Ctrl+C to stop)"
	$(FLINK_K) port-forward svc/fraud-detector-rest 8081:8081

consume-alerts:
	$(KUBECTL) exec fraud-dual-role-0 -- bin/kafka-console-consumer.sh \
		--bootstrap-server localhost:9092 --topic fraud-alerts --from-beginning \
		--isolation-level read_committed

kill-taskmanager:
	$(FLINK_K) delete pod -l app=fraud-detector,component=taskmanager

temporal-server:
	@echo "Temporal UI: http://127.0.0.1:8233  |  gRPC: 127.0.0.1:7233"
	temporal server start-dev --db-filename /tmp/fraud-lab-temporal.db

temporal-worker:
	$(SERVICE) temporal-worker

alert-bridge:
	$(SERVICE) alert-bridge $(ARGS)

decide:
	$(SERVICE) decide $(ARGS)

observability:
	kubectl --context $(PROFILE) apply -f infra/observability/stack.yaml
	kubectl --context $(PROFILE) -n monitoring rollout status deployment/kafka-exporter --timeout=3m
	kubectl --context $(PROFILE) -n monitoring rollout status deployment/prometheus --timeout=3m
	kubectl --context $(PROFILE) -n monitoring rollout status deployment/grafana --timeout=3m

prometheus-ui:
	@echo "Prometheus UI: http://127.0.0.1:9090 (Ctrl+C to stop)"
	kubectl --context $(PROFILE) -n monitoring port-forward svc/prometheus 9090:9090

grafana-ui:
	@echo "Grafana UI: http://127.0.0.1:3000  (admin / admin, Ctrl+C to stop)"
	kubectl --context $(PROFILE) -n monitoring port-forward svc/grafana 3000:3000

stop:
	-docker rm -f $(PORTS_CONTAINER)
	minikube stop --profile $(PROFILE)

destroy:
	-docker rm -f $(PORTS_CONTAINER)
	minikube delete --profile $(PROFILE)
