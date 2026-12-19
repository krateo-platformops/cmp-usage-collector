# Build environment
# -----------------
FROM golang:1.27.5-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS builder
LABEL stage=builder

ARG DEBIAN_FRONTEND=noninteractive
ARG VERSION=dev

SHELL ["/bin/bash", "-o", "pipefail", "-c"]
# hadolint ignore=DL3008
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && \
  update-ca-certificates && \
  rm -rf /var/lib/apt/lists/*

WORKDIR /src

COPY go.mod go.mod
COPY go.sum go.sum
# cache deps before copying source, so source changes don't invalidate the download layer
RUN go mod download

COPY main.go main.go
COPY internal/ internal/
COPY cmd/ cmd/

RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.build=${VERSION}" -o /bin/manager main.go && \
  CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.build=${VERSION}" -o /bin/host-meter ./cmd/host-meter

# Deployment environment
# ----------------------
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /bin/manager /bin/manager
COPY --from=builder /bin/host-meter /bin/host-meter

EXPOSE 8080 8081

# Numeric, not the distroless name "nonroot": with runAsNonRoot the kubelet can only verify
# a numeric UID, and refuses a named user ("image has non-numeric user (nonroot)").
USER 65532:65532

ENTRYPOINT ["/bin/manager"]
