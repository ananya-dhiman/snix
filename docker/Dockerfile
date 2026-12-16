# Builds the fake-backend binary only. The proxy under test runs
# natively on the host: containers exist to control the backends'
# *environment* (CPU share, freezing, hard kills), not to package Snix.
# Keeping the proxy on the host means race builds, pprof and log
# reading all stay trivial, and the proxy needs no container-IP
# discovery — it talks to published ports on localhost.

FROM golang:1.27-alpine AS build
WORKDIR /src

# go.mod and go.sum first so dependency downloads are cached separately
# from source edits. go.sum is what makes the download verifiable: without
# it, go fetches whatever the proxy serves and checks it against nothing.
COPY go.mod go.sum ./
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
