# Copyright (c) 2026 OpenBKN
# SPDX-License-Identifier: LicenseRef-OpenBKN
# Licensed under the OpenBKN License, a modified Apache 2.0 with Additional
# Conditions. See LICENSE-OPENBKN.txt in the repository root for the full text.

FROM golang:1.26.9 AS builder

# Go module proxy override; keeps the default upstream behavior when not passed.
ARG GOPROXY_URL="https://mirrors.cloud.tencent.com/go|https://goproxy.cn|https://mirrors.aliyun.com/goproxy|https://goproxy.io,direct"
ENV GOPROXY=${GOPROXY_URL}

WORKDIR /workspace

COPY go.mod go.sum ./
ARG TARGETOS
ARG TARGETARCH

RUN --mount=type=cache,id=agent-observability-go-mod-${TARGETARCH},target=/go/pkg/mod,sharing=locked \
    --mount=type=cache,id=agent-observability-go-build-${TARGETARCH},target=/root/.cache/go-build,sharing=locked \
    go mod download

COPY . .

RUN --mount=type=cache,id=agent-observability-go-mod-${TARGETARCH},target=/go/pkg/mod,sharing=locked \
    --mount=type=cache,id=agent-observability-go-build-${TARGETARCH},target=/root/.cache/go-build,sharing=locked \
    set -eux; \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-amd64} \
      go build -o /out/agent-observability .; \
    CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-amd64} \
      go build -o /out/historical-data-validate ./cmd/historical-data-validate

FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /app

COPY --from=builder /out/agent-observability /app/agent-observability
COPY --from=builder /out/historical-data-validate /app/historical-data-validate
COPY --from=builder /workspace/docs/swagger /app/docs/swagger
COPY --from=builder /workspace/locale /app/locale

EXPOSE 8080

ENTRYPOINT ["/app/agent-observability"]
