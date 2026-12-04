# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN set -eu; \
    find cmd internal go.mod go.sum -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > /tmp/relay-sources; \
    build_id=$(sha256sum /tmp/relay-sources | cut -c1-10); \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w -X relay/internal/admin.buildID=$build_id" -o /out/relay ./cmd/relay \
 && mkdir -p /out/data /out/etc

# Static binary, no shell, runs as uid 65532 (nonroot).
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/relay /relay
# An empty /data owned by the nonroot user, so a new volume is writable.
COPY --from=build --chown=65532:65532 /out/data /data
COPY --from=build --chown=65532:65532 /out/etc /etc/relay
COPY --chown=65532:65532 docker/config.default.yaml /etc/relay/config.yaml
ENV RELAY_CONFIG=/etc/relay/config.yaml
WORKDIR /etc/relay
USER 65532:65532
VOLUME /data
EXPOSE 8080 8081
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["/relay", "healthcheck"]
ENTRYPOINT ["/relay"]
CMD ["serve"]
