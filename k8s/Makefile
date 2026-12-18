# Kubernetes (kind) for snix. Run from this directory.
#
#   make up      create the cluster, load both images, deploy
#   make images  rebuild both images and load them (after code changes)
#   make monitoring   Prometheus on :9090, Grafana on :3000
#   make e3 CPU=300m RUNS=3   snix vs kube-proxy with one slow backend
#   make e4 PART=limits RUNS=3   1, 2 and 4 snix replicas (or PART=health)
#   make status  pods, services, and the pool snix discovered
#   make down    delete the whole cluster
#
# Images are built here with the same Dockerfiles as docker/, then copied
# into the cluster with `kind load` (decision D2: no registry).

CLUSTER := snix
KC      := kubectl --context kind-$(CLUSTER)

.PHONY: up cluster images apply monitoring e3 e4 status logs down

up: cluster images apply status

cluster:
	@kind get clusters 2>/dev/null | grep -qx $(CLUSTER) || kind create cluster --config kind.yaml

# rmi first: Docker 29 refuses to retag an existing image and says
# "Successfully built" anyway (see docker/Makefile, rebuild).
images:
	-docker rmi -f snix-backend:dev snix-proxy:dev 2>/dev/null
	docker build -f ../docker/Dockerfile -t snix-backend:dev ..
	docker build -f ../docker/proxy.Dockerfile -t snix-proxy:dev ..
	kind load docker-image --name $(CLUSTER) snix-backend:dev snix-proxy:dev
	-$(KC) -n snix rollout restart deployment 2>/dev/null

apply:
	$(KC) apply -f namespace.yaml
	$(KC) apply -f backend.yaml -f snix.yaml
	$(KC) -n snix rollout status deployment/backend --timeout=120s
	$(KC) -n snix rollout status deployment/snix --timeout=120s

# Grafana's files come from docker/monitoring, so both setups share one
# dashboard. create --dry-run | apply is the idempotent form of `create
# configmap`. The third-party images are copied in from the host's Docker
# when it has them; otherwise the node pulls them itself.
GRAF := ../docker/monitoring/grafana
CM   = $(KC) -n monitoring create configmap $(1) --from-file=$(2) --dry-run=client -o yaml | $(KC) apply -f -

monitoring:
	-kind load docker-image --name $(CLUSTER) prom/prometheus:v3.5.0 grafana/grafana:12.1.0
	$(KC) create namespace monitoring --dry-run=client -o yaml | $(KC) apply -f -
	$(call CM,grafana-datasources,$(GRAF)/provisioning/datasources)
	$(call CM,grafana-providers,$(GRAF)/provisioning/dashboards)
	$(call CM,grafana-dashboards,$(GRAF)/dashboards)
	$(KC) apply -f monitoring.yaml
	$(KC) -n monitoring rollout status deployment/prometheus --timeout=240s
	$(KC) -n monitoring rollout status deployment/grafana --timeout=240s
	@echo "Grafana http://localhost:3000   Prometheus http://localhost:9090"

CPU  ?= 300m
RUNS ?= 3
e3:
	docker image inspect snix-loadgen:dev >/dev/null 2>&1 || docker build -f ../docker/loadgen.Dockerfile -t snix-loadgen:dev ..
	kind load docker-image --name $(CLUSTER) snix-loadgen:dev
	./e3.sh $(CPU) $(RUNS)

PART ?= limits
e4:
	docker image inspect snix-loadgen:dev >/dev/null 2>&1 || docker build -f ../docker/loadgen.Dockerfile -t snix-loadgen:dev ..
	kind load docker-image --name $(CLUSTER) snix-loadgen:dev
	./e4.py $(PART) $(RUNS)

status:
	@$(KC) -n snix get pods -o wide
	@echo
	@$(KC) -n snix get svc
	@echo
	@$(KC) -n snix logs deployment/snix | grep -E "discovery:" | tail -5

logs:
	$(KC) -n snix logs -f deployment/snix

down:
	kind delete cluster --name $(CLUSTER)
