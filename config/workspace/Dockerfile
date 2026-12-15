FROM golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f AS go-toolchain

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS workspace
LABEL org.opencontainers.image.source="https://github.com/softcane/managed-agent-orchestrator"
COPY LICENSE /licenses/managed-agent-orchestrator/LICENSE
COPY helper-notices /licenses/mao-workspace
COPY collect-debian-licenses.sh /usr/local/bin/collect-debian-licenses
RUN apt-get update \
    && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends \
       bash bubblewrap ca-certificates curl gcc git jq libc6-dev make python3 python3-venv ripgrep \
    && collect-debian-licenses /licenses \
    && rm /usr/local/bin/collect-debian-licenses \
    && groupadd --gid 10001 worker \
    && useradd --create-home --uid 10001 --gid 10001 --shell /bin/bash worker \
    && install -d -o 10001 -g 10001 /workspace
COPY --from=go-toolchain /usr/local/go /usr/local/go
COPY --chmod=0555 mao-workspace /usr/local/bin/mao-workspace
ENV PATH=/usr/local/go/bin:$PATH \
    HOME=/home/worker \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
WORKDIR /workspace
USER 10001:10001

FROM --platform=$BUILDPLATFORM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS downloads
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /download

FROM downloads AS codex
ARG TARGETARCH
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) triplet=x86_64-unknown-linux-musl; checksum=65a1b2a60fb8c4190d9be43bd895654e92e698afb2b37cab8b8ec77d8405289c ;; \
      arm64) triplet=aarch64-unknown-linux-musl; checksum=b64219942154665ffd63a27f70b60be1274860501978a20d29ffafe47709f2da ;; \
      *) exit 1 ;; \
    esac; \
    curl --fail --silent --show-error --location --retry 3 \
      "https://github.com/openai/codex/releases/download/rust-v0.172.0-alpha.2/codex-${triplet}.tar.gz" -o connector.tar.gz; \
    printf '%s  connector.tar.gz\n' "$checksum" | sha256sum -c -; \
    tar -xzf connector.tar.gz "codex-${triplet}"; \
    install -m 0555 "codex-${triplet}" codex.real; \
    rm connector.tar.gz "codex-${triplet}"

FROM downloads AS ant
ARG TARGETARCH
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) checksum=7ceefc3bb4143dfc11205d4ab8f2c9aab9d8f5b620c2ae018eb1e1fafc7e797a ;; \
      arm64) checksum=3505108a4db39b303308daa7b1bdf875388b1224751f3ae696ea39ba7aa03aa1 ;; \
      *) exit 1 ;; \
    esac; \
    curl --fail --silent --show-error --location --retry 3 \
      "https://github.com/anthropics/anthropic-cli/releases/download/v2.12.0/ant_2.12.0_linux_${TARGETARCH}.tar.gz" -o connector.tar.gz; \
    printf '%s  connector.tar.gz\n' "$checksum" | sha256sum -c -; \
    tar -xzf connector.tar.gz ant; \
    install -m 0555 ant ant.real; \
    rm connector.tar.gz ant

FROM workspace AS openai
USER root
COPY --from=codex /download/codex.real /usr/local/bin/codex.real
COPY codex-notices /licenses/codex
COPY --chmod=0555 start-connector /usr/local/bin/codex
RUN sha256sum /usr/local/bin/codex.real > /licenses/codex/BINARY_SHA256
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/codex"]
CMD ["exec-server"]

FROM workspace AS anthropic
USER root
# Pod disruption must not become an ant SIGTERM-driven work.stop. The
# orchestrator explicitly stops native work before deleting owned compute.
STOPSIGNAL SIGKILL
COPY --from=ant /download/ant.real /usr/local/bin/ant.real
COPY anthropic-notices /licenses/anthropic-cli
COPY --chmod=0555 start-connector /usr/local/bin/ant
RUN go version -m -json /usr/local/bin/ant.real > /licenses/anthropic-cli/binary-build-info.json \
    && sha256sum /usr/local/bin/ant.real > /licenses/anthropic-cli/BINARY_SHA256
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/ant"]
CMD ["beta:worker", "run"]
