FROM --platform=$BUILDPLATFORM golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
ARG TARGETOS=linux
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum LICENSE ./
COPY hack/collect-go-licenses.sh /usr/local/bin/collect-go-licenses
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
RUN GOBIN=/license-tools go install github.com/google/go-licenses/v2@v2.0.1
RUN go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
ARG BUILD_VERSION
RUN test -n "$BUILD_VERSION" && CGO_ENABLED=0 GOOS="$TARGETOS" GOARCH="$TARGETARCH" \
    go build -trimpath -buildvcs=false -ldflags="-X main.buildVersion=$BUILD_VERSION" -o /out/orchestrator ./cmd/orchestrator

RUN GOOS="$TARGETOS" GOARCH="$TARGETARCH" GOTOOLCHAIN=local GO_LICENSES=/license-tools/go-licenses \
    collect-go-licenses /out/notices /out/orchestrator ./cmd/orchestrator

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
COPY LICENSE /licenses/managed-agent-orchestrator/LICENSE
COPY hack/collect-debian-licenses.sh /usr/local/bin/collect-debian-licenses
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends git ca-certificates \
    && collect-debian-licenses /licenses && rm /usr/local/bin/collect-debian-licenses
RUN mkdir -p /var/lib/mao/artifacts \
    && chown -R 65532:65532 /var/lib/mao
COPY --from=build /out/notices /licenses/orchestrator
COPY --from=build /out/orchestrator /orchestrator
ARG BUILD_VERSION
LABEL org.opencontainers.image.source="https://github.com/softcane/managed-agent-orchestrator" \
      org.opencontainers.image.revision="$BUILD_VERSION"
USER 65532:65532
ENTRYPOINT ["/orchestrator"]
