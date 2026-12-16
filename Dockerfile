# Stage 1: Clean Angular UI build directly from web/src/
FROM node:22.12-bookworm-slim AS web-builder
WORKDIR /src/web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

# Stage 2: Reproducible Go binary pinned to go.mod toolchain version
FROM golang:1.27.4-bookworm AS go-builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -o /out/cadts ./cmd/cadts

# Stage 3: Minimal non-root runtime image (read-only rootfs compatible)
FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=go-builder /out/cadts /usr/local/bin/cadts
COPY --from=web-builder /src/web/dist/workbench/browser /app/web
ENV CADTS_WEB_DIR=/app/web
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/cadts"]
CMD ["api"]
