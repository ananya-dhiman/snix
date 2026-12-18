# Fault harness for the Snix backend pool.
#
# The proxy under test runs natively on the host; these targets only
# manipulate the backends' environment. Run everything from this
# directory: `make up`, then a fault target, then `make reset`.
#
# TARGET is the backend the fault hits. b5 is the default so b1-b4
# stay as a healthy control group.

COMPOSE := docker compose -f compose.yml
MONITOR := docker compose -f monitoring/compose.yml
TARGET  ?= b5
CPUS    ?= 0.25
POOL    := b1=localhost:9001,b2=localhost:9002,b3=localhost:9003,b4=localhost:9004,b5=localhost:9005

.PHONY: help proxy-image up down build rebuild ps logs status pause unpause kill recover throttle throttle-all reset pool monitor-up monitor-down disc-up disc-scale disc-down disc-logs

help:
	@echo "Pool"
	@echo "  make build          build the backend image"
	@echo "  make rebuild        rebuild the image and replace the pool (use this after editing backends/)"
	@echo "  make up             start all five backends and wait for healthy"
	@echo "  make down           stop and remove them"
	@echo "  make ps / status    what is running, and each one's CPU quota"
	@echo "  make pool           print the -backends flag for the proxy"
	@echo "  make proxy-image    build the snix proxy image (snix-proxy:dev), for containers / Kubernetes"
	@echo ""
	@echo "Faults (TARGET=b5 by default, CPUS=0.25)"
	@echo "  make pause          freeze TARGET: connections stay open, nothing answers (black hole)"
	@echo "  make unpause        thaw TARGET"
	@echo "  make kill           SIGKILL TARGET: connections refused (hard death)"
	@echo "  make recover        start TARGET again"
	@echo "  make throttle       cut TARGET to CPUS cores (noisy neighbour)"
	@echo "  make throttle-all   cut every backend to CPUS (correlated slowness)"
	@echo "  make reset          unpause, restart and un-throttle everything"
	@echo ""
	@echo "Discovery (P4: snix in a container, finding a scaled pool by DNS)"
	@echo "  make disc-up        rebuild both images, start a pool of 3 + snix on :8090/:8091"
	@echo "  make disc-scale N=6 resize the pool while traffic runs"
	@echo "  make disc-logs      follow snix's log (discovery lines show + / - / removed)"
	@echo "  make disc-down      stop it"
	@echo ""
	@echo "Monitoring (independent of the pool: survives make reset/rebuild)"
	@echo "  make monitor-up     Prometheus on :9090, Grafana on :3000 (dashboard: snix)"
	@echo "  make monitor-down   stop them"
	@echo ""
	@echo "Proxy, on the host:"
	@echo "  go run ./proxy -backends \"$(POOL)\" -limit adaptive"

# Built with plain `docker build`, once, rather than `compose build`:
# all five services share this image, and compose would build it five
# times in parallel with every copy racing to apply the same tag.
build:
	docker build -f Dockerfile -t snix-backend:dev ..

# The proxy's own image, for running snix in a container (P5). Not
# used by the benchmarks, which run the proxy natively on the host.
proxy-image:
	docker build -f proxy.Dockerfile -t snix-proxy:dev ..

# Use this after editing backends/, not `make build`.
#
# Docker 29's image store refuses to retag an image that already
# exists, and it fails *after* printing "Successfully built", so it
# reads like a success while the old image stays tagged and the
# containers keep serving the previous build. For a benchmark harness
# that is the worst failure mode there is: the code under test is not
# the code running, and nothing says so.
#
# Dropping the tag first fixes it, but `docker rmi` cannot remove an
# image a container still references, so the pool has to come down
# before the tag can go. Hence down -> rmi -> build -> up, in that
# order, every time.
rebuild:
	$(COMPOSE) down
	-docker rmi -f snix-backend:dev 2>/dev/null
	docker build -f Dockerfile -t snix-backend:dev ..
	$(COMPOSE) up -d --wait
	@$(MAKE) --no-print-directory status

# --wait blocks until every healthcheck passes, so a benchmark started
# straight after this is not measuring container startup.
up:
	$(COMPOSE) up -d --wait
	@echo "pool up. proxy flag:"
	@echo "  -backends \"$(POOL)\""

down:
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

pool:
	@echo "$(POOL)"

# NanoCpus/1e9 is the live CPU quota, which is what `docker update`
# changes. Printing it is the only way to be sure a throttle actually
# landed rather than being silently ignored. Divided in awk rather
# than the Go template, because `divf` is not in every Docker
# version's template engine.
status:
	@printf "%-10s %-10s %-8s %s\n" CONTAINER STATE CPUS HEALTH
	@for c in b1 b2 b3 b4 b5; do \
	  n=snix-$$c; \
	  if docker inspect $$n >/dev/null 2>&1; then \
	    printf "%-10s %-10s %-8s %s\n" "$$n" \
	      "$$(docker inspect -f '{{.State.Status}}' $$n)" \
	      "$$(docker inspect -f '{{.HostConfig.NanoCpus}}' $$n | awk '{if ($$1>0) printf "%.2f", $$1/1000000000; else printf "-"}')" \
	      "$$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}-{{end}}' $$n)"; \
	  else printf "%-10s %s\n" "$$n" "absent"; fi; \
	done

# --- faults ---

# SIGSTOP via the freezer cgroup. The crucial property: the socket
# stays open and nothing is refused, so the proxy's only symptom is
# silence. This is the one fault that cannot be simulated with an
# application flag, because the app has to stop answering WITHOUT
# closing the connection.
pause:
	docker pause snix-$(TARGET)
	@echo "snix-$(TARGET) frozen: connections open, nobody answering"

unpause:
	docker unpause snix-$(TARGET)

# SIGKILL, no graceful shutdown. Connections are refused immediately,
# which is the fast-failure case retry exists for.
kill:
	docker kill -s KILL snix-$(TARGET)
	@echo "snix-$(TARGET) dead: connections refused"

recover:
	$(COMPOSE) start $(TARGET)
	@echo "snix-$(TARGET) restarting; probation cooldown is 10s and the"
	@echo "adaptive limit then has to climb from its floor"

# A real cut to CPU share, which reduces how much work the backend can
# do *in parallel*. That is the difference that matters: the
# application's -degrade-factor flag only multiplies sleep time, so it
# changes latency while leaving concurrency capacity untouched. Only
# this can test whether an adaptive limit tracks capacity that moves.
throttle:
	docker update --cpus $(CPUS) snix-$(TARGET)
	@echo "snix-$(TARGET) throttled to $(CPUS) cpus"

throttle-all:
	docker update --cpus $(CPUS) snix-b1 snix-b2 snix-b3 snix-b4 snix-b5
	@echo "whole pool throttled to $(CPUS) cpus: correlated slowness,"
	@echo "the case the hedge budget exists for"

# Idempotent: safe to run whatever state the pool is in, which matters
# because a half-reset pool silently poisons the next benchmark.
reset:
	-docker unpause snix-b1 snix-b2 snix-b3 snix-b4 snix-b5 2>/dev/null
	-docker update --cpus 1.0 snix-b1 snix-b2 snix-b3 snix-b4 snix-b5 2>/dev/null
	$(COMPOSE) up -d --wait
	@$(MAKE) --no-print-directory status

# --- monitoring ---

# Separate compose project, so pool teardowns never take the graph
# history with them. Prometheus scrapes the proxy's -admin port on the
# host; nothing shows until the proxy is running.
monitor-up:
	$(MONITOR) up -d
	@echo "Grafana:    http://localhost:3000  (dashboard: snix)"
	@echo "Prometheus: http://localhost:9090/targets  (snix should read UP once the proxy runs)"

monitor-down:
	$(MONITOR) down

# Discovery harness. Separate project (snix-disc) and file, so the
# benchmark pool above is untouched. Both images are rebuilt with the
# same rmi-first dance as `rebuild`, for the same Docker 29 reason.
DISC := docker compose -f discovery.yml

disc-up:
	$(DISC) down
	-docker rmi -f snix-proxy:dev snix-backend:dev 2>/dev/null
	docker build -f Dockerfile -t snix-backend:dev ..
	docker build -f proxy.Dockerfile -t snix-proxy:dev ..
	$(DISC) up -d --wait pool
	$(DISC) up -d snix
	@echo "snix on :8090 (admin :8091), pool of 3. Try: make disc-scale N=6"

# --no-recreate: only add or remove replicas, never restart the ones
# already serving, or every resize would look like a mass failure.
disc-scale:
	$(DISC) up -d --no-recreate --scale pool=$(N) pool

disc-logs:
	$(DISC) logs -f snix

disc-down:
	$(DISC) down
