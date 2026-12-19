# Historical compatibility fixture only; do not publish or deploy in production.
# The original public registry images are no longer available.
FROM golang:1.26.12-alpine AS build
RUN apk add --no-cache git ca-certificates
ENV GOTOOLCHAIN=go1.22.12 CGO_ENABLED=0
RUN mkdir -p /out/minio-license /out/mc-license
WORKDIR /src
RUN git clone --depth 1 --branch RELEASE.2024-10-13T13-34-11Z https://github.com/minio/minio.git minio && \
    cd minio && test "$(git rev-parse HEAD)" = d10bb7e1b667c2df72c394ef1fa52ab4a6802d0f && \
    go build -mod=readonly -tags kqueue -trimpath -ldflags "$(MINIO_RELEASE=RELEASE go run buildscripts/gen-ldflags.go 2024-10-13T13:34:11Z)" -o /out/minio . && \
    cp LICENSE CREDITS /out/minio-license/
RUN git clone --depth 1 --branch RELEASE.2024-10-08T09-37-26Z https://github.com/minio/mc.git mc && \
    cd mc && test "$(git rev-parse HEAD)" = cf128de2cf42e763e7bd30c6df8b749fa94e0c10 && \
    go build -mod=readonly -trimpath -ldflags "$(MC_RELEASE=RELEASE go run buildscripts/gen-ldflags.go 2024-10-08T09:37:26Z)" -o /out/mc . && \
    cp LICENSE CREDITS /out/mc-license/
FROM busybox:1.37.0
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/minio /out/mc /usr/bin/
COPY --from=build /out/minio-license /licenses/minio/
COPY --from=build /out/mc-license /licenses/mc/
ENV MC_CONFIG_DIR=/tmp/.mc MINIO_UPDATE=off
ENTRYPOINT ["minio"]
CMD ["server", "/data"]
