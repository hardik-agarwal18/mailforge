# syntax=docker/dockerfile:1.7

# Build every MailForge command from the same source revision so all
# containers deployed from this image share one consistent application build.
FROM golang:1.26.8-alpine AS builder

WORKDIR /src

RUN apk add --no-cache git

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations

# Goose is included so the same image can run schema migrations as a one-off
# task. CGO is enabled here because the Goose CLI may include optional drivers.
RUN mkdir -p /out && CGO_ENABLED=0 GOBIN=/out go install github.com/pressly/goose/v3/cmd/goose@v3.29.0

# Build every executable package under cmd/ as a separate binary.
RUN set -eu; \
    mkdir -p /out; \
    packages="$(go list -f '{{if eq .Name "main"}}{{.ImportPath}}{{end}}' ./cmd/...)"; \
    printf '%s\n' "$packages" | while IFS= read -r package; do \
      [ -n "$package" ] || continue; \
      name="${package##*/}"; \
      echo "Building ${name}"; \
      CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "/out/${name}" "$package"; \
    done

# Small runtime with CA certificates for Neon, Upstash TLS, and outbound SMTP.
FROM alpine:3.22 AS runtime

RUN apk add --no-cache ca-certificates tzdata wget \
    && addgroup -S -g 10001 mailforge \
    && adduser -S -D -H -u 10001 -G mailforge mailforge

WORKDIR /app

COPY --from=builder --chown=10001:10001 /out/ /app/bin/
COPY --from=builder --chown=0:0 /out/goose /usr/local/bin/goose
COPY --from=builder --chown=0:0 /src/migrations/ /app/migrations/

ENV HOME=/tmp
USER 10001:10001

EXPOSE 1587 2526 9091 9095 9096
STOPSIGNAL SIGTERM

# Compose and Render override CMD to select the process for each service.
CMD ["/app/bin/delivery-worker"]
