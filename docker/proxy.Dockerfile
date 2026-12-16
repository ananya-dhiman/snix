# The snix proxy image, for running snix in containers (Kubernetes,
# P5). Benchmarks still run the proxy natively on the host (see
# Dockerfile): race builds, pprof and log reading stay trivial there.
#
# Build from the repo root: docker build -f docker/proxy.Dockerfile .

FROM golang:1.27-alpine AS build
WORKDIR /src

# go.mod and go.sum first, so the dependency download is a cached
# layer that source edits do not invalidate.
COPY go.mod go.sum ./
RUN go mod download

COPY proxy/ ./proxy/
# CGO off: a static binary, which is what lets the final image have no
# libc at all. -trimpath drops local paths from the binary; -s -w drop
# the symbol and debug tables (~30% smaller; pprof still works).
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/snix ./proxy

# distroless static (decided 16 Dec 2026): just the binary, CA certs,
# tzdata and a non-root user. No shell and no package manager, so
# nothing for an attacker to use and nothing to patch. The cost is no
# `docker exec sh`; debug with `kubectl debug` (an ephemeral container
# with tools, attached to the pod) instead.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/snix /snix
# Data port, then admin (metrics, healthz, readyz).
EXPOSE 8090 8091
USER nonroot:nonroot
ENTRYPOINT ["/snix"]
