# Builds the fake-backend binary only. The proxy under test runs
# natively on the host: containers exist to control the backends'
# *environment* (CPU share, freezing, hard kills), not to package Snix.
# Keeping the proxy on the host means race builds, pprof and log
# reading all stay trivial, and the proxy needs no container-IP
# discovery — it talks to published ports on localhost.

FROM golang:1.27-alpine AS build
WORKDIR /src

# go.mod first so dependency resolution is cached separately from
# source edits. There are no third-party deps today, but the layer
# costs nothing and stops that from becoming a surprise later.
COPY go.mod ./
RUN go mod download

COPY backends/ ./backends/
# CGO off so the binary is static and runs on a bare image.
RUN CGO_ENABLED=0 go build -o /out/backends ./backends

FROM alpine:3.21
# curl is for compose's healthcheck, which has to be able to tell
# "container is up" from "process is answering HTTP".
RUN apk add --no-cache curl
COPY --from=build /out/backends /usr/local/bin/backends
ENTRYPOINT ["/usr/local/bin/backends"]
