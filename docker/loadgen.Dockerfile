# The load generator, for running inside the cluster (k8s/e3.sh). There
# it reaches a ClusterIP Service the way any in-cluster client does, with
# no host-to-cluster hop in the measurement.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY loadgen/ ./loadgen/
RUN CGO_ENABLED=0 go build -trimpath -o /out/loadgen ./loadgen

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/loadgen /loadgen
ENTRYPOINT ["/loadgen"]
