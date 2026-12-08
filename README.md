<div align="center">

# MailForge

### A Go-based SMTP submission and asynchronous outbound email delivery engine

[![CI](https://github.com/hardik-agarwal18/mailforge/actions/workflows/ci.yml/badge.svg)](https://github.com/hardik-agarwal18/mailforge/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.26.8-00ADD8?logo=go)](https://go.dev/dl/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis_Streams-7.4-DC382D?logo=redis&logoColor=white)](https://redis.io/docs/latest/develop/data-types/streams/)

**Accept. Persist. Queue. Deliver. Observe.**

MailForge accepts authenticated SMTP submissions, persists delivery intent in PostgreSQL, distributes work through Redis Streams, and delivers messages asynchronously through SMTP. It is designed around durable state, per-recipient processing, retry safety, and operational visibility.

[Architecture](#architecture) · [Quick start](#quick-start-with-docker-compose) · [Features](#capabilities) · [Testing](#testing) · [Documentation](#documentation)

</div>

---

## What is MailForge?

MailForge is a self-built mail-delivery backend written in Go. It handles the backend lifecycle of an outbound email: authenticated submission, message validation, durable persistence, asynchronous delivery, retry scheduling, delivery-status tracking, bounce processing, and monitoring.

It is **not** a Gmail replacement or a hosted mailbox product. It does not provide a web inbox, IMAP, POP3, contact management, or end-user mailbox synchronization.

The project focuses on engineering problems that appear in distributed delivery systems:

- How do you avoid accepting a message without durably recording the work required to deliver it?
- How do workers coordinate when multiple consumers process the same queue?
- How do you distinguish a temporary SMTP failure from a permanent one?
- What should happen when the remote server may have accepted a message but the connection disappears before the sender receives the final response?
- How do retries, bounce notifications, and operator actions avoid creating duplicate side effects?
- How can an operator inspect the state of a message and understand why it reached that state?

MailForge explores these problems through PostgreSQL transactions, a transactional outbox, Redis Streams, recipient leases, explicit delivery states, idempotent DSN processing, and Prometheus-based observability.

> **Project status:** This is an actively developed engineering/portfolio project. The included Docker Compose environment is intended for local development and demonstrations. The repository has not been independently penetration-tested and should not be treated as a production-ready public mail service.

## Capabilities

### SMTP submission and intake

- Authenticated SMTP submission using STARTTLS and SMTP AUTH (`PLAIN` / `LOGIN`).
- SMTP credentials stored as password hashes rather than plaintext passwords.
- Sender authorization against the credential's primary address and verified sending domains.
- DNS TXT ownership verification for additional sending domains.
- Redis-backed, distributed SMTP AUTH attempt limiting.
- Per-account and per-source-IP submission and recipient quotas.
- Connection, authentication, DATA, and recipient-count limits.
- RFC 5322 message intake and MIME parsing, including text, HTML, and attachment metadata.

### Durable delivery pipeline

- PostgreSQL persistence for messages, recipients, delivery attempts, status events, quotas, and outbox events.
- Transactional creation of message/recipient records and the initial outbox event.
- Outbox publisher that transfers due work to Redis Streams.
- Redis consumer groups with pending-entry recovery and concurrent workers.
- PostgreSQL recipient leases and heartbeats to coordinate active delivery.
- Per-recipient retry scheduling with configurable delays, maximum age, and attempt limits.
- Outbound SMTP using DNS MX resolution or an explicitly configured relay.
- Configurable SMTP TLS policy and classification of temporary and permanent remote responses.
- Explicit `unknown` outcome for ambiguous SMTP acceptance instead of blindly retrying a message that may already have been accepted.

### Authenticity, bounces, and suppression

- DKIM signing for outbound messages.
- Keyset-based DKIM configuration with active/retiring selectors and hot reload; invalid updates retain the last-known-good signer.
- Per-recipient, per-attempt VERP return paths authenticated with HMAC; stale reports from earlier attempts are retained for audit without changing current delivery state.
- Inbound DSN receiver with trusted-peer controls and optional mutual TLS.
- RFC 3464 delivery-status report parsing and recipient correlation.
- Idempotent DSN persistence and hard-bounce suppression.

### Operations and observability

- Delivery-status CLI for read-only inspection of recipient state and event history.
- Audited operator reconciliation for ambiguous (`unknown`) delivery outcomes.
- Outbox inspection and replay tooling for dead events.
- Prometheus metrics and PostgreSQL connection-pool instrumentation.
- Provisioned Grafana dashboards and Prometheus alert rules.
- Dockerized local stack with PostgreSQL, Redis, Mailpit, Prometheus, Grafana, and Alertmanager.
- Integration tests, race tests, CI checks, benchmark tooling, and worker-scaling automation.

---

## Architecture

MailForge separates message acceptance from delivery. The SMTP submission process commits the message, its recipients, and the initial outbox intent together. A publisher transfers that durable intent into Redis Streams, where delivery workers process each recipient independently.

```mermaid
flowchart TD
    A[SMTP client] --> B[SMTP submission<br/>STARTTLS + AUTH]
    B --> C[Message service<br/>MIME parsing and validation]
    C -->|Single PostgreSQL transaction| D[(PostgreSQL<br/>messages + recipients + outbox)]
    D --> E[Outbox publisher]
    E --> F[(Redis Streams<br/>consumer group)]
    F --> G[Delivery workers]
    G --> H[Recipient lease and attempt state]
    G --> I[DKIM signing]
    I --> J[Outbound SMTP client]
    J --> K[Recipient MX or configured relay]
    J --> H
    K -->|Delivery status notification| L[VERP bounce receiver]
    L --> M[HMAC verification + DSN parser]
    M --> H
    H --> N[Delivery status CLI]
    H --> O[Prometheus]
    O --> P[Grafana / Alertmanager]
```

### Main components

| Component | Responsibility |
|---|---|
| `smtp-submission` | Accepts authenticated, TLS-protected SMTP submissions and enforces sender authorization and quotas. |
| Message service | Parses and validates the message, then persists message, recipient, and outbox records atomically. |
| PostgreSQL | Durable source of truth for message content, recipient state, attempts, events, credentials, suppressions, and outbox records. |
| `outbox-publisher` | Claims due outbox records and publishes delivery work to Redis Streams. |
| Redis Streams | Distributes delivery work and tracks consumer-group pending entries. |
| `delivery-worker` | Acquires recipient leases, signs messages when configured, sends SMTP transactions, and persists outcomes. |
| `smtp-bounce` | Receives per-recipient DSNs, validates attempt-scoped VERP correlation, and applies idempotent delivery-status updates. |
| Observability stack | Exposes metrics and dashboards for inspecting service and delivery behavior. |

### Delivery lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: Accepted and persisted
    pending --> delivering: Worker acquires lease
    deferred --> delivering: Retry becomes due
    delivering --> delivered: Remote SMTP server accepts
    delivering --> deferred: Temporary failure
    delivering --> bounced: Permanent failure
    delivering --> unknown: Acceptance outcome is ambiguous
    delivering --> pending: Lease recovery / retryable work
    unknown --> delivered: Operator confirms acceptance
    unknown --> pending: Operator authorizes retry
```

The state machine is intentionally conservative. An SMTP `250` response from the next hop means that server accepted responsibility for the message; it does **not** prove inbox placement or final delivery to a person's mailbox.

## Engineering guarantees and trade-offs

MailForge aims to make failure behavior explicit instead of hiding it behind a generic `sent` flag.

| Design | What it provides | What it does not provide |
|---|---|---|
| PostgreSQL transactional outbox | Message acceptance and initial delivery intent are committed together. | It does not make Redis or SMTP part of the PostgreSQL transaction. |
| Redis Streams consumer groups | Work distribution, pending-entry tracking, and consumer recovery. | Redis is not the authoritative store for recipient state. |
| Recipient leases | Coordination that prevents multiple workers from intentionally delivering the same recipient concurrently. | A lease cannot prove whether a remote SMTP server accepted DATA after a network failure. |
| Retry policy | Controlled retries for known temporary failures. | Retrying an ambiguous outcome can create duplicate email, so ambiguous cases are not blindly retried. |
| DSN idempotency | Repeated reports for the same recipient/report hash do not repeat status and suppression side effects. | It does not authenticate the DSN body or prove the identity of the authoring MTA. |
| DKIM signing | Cryptographic signing of outbound messages when configured. | DKIM signing alone does not guarantee inbox placement or implement full SPF/DMARC enforcement. |

### Recipient states

| State | Meaning |
|---|---|
| `pending` | Accepted and eligible for delivery. |
| `delivering` | A worker currently owns the recipient's delivery lease. |
| `deferred` | A temporary failure occurred and a future retry is scheduled. |
| `delivered` | The next-hop SMTP server accepted the message. |
| `bounced` | A permanent SMTP failure or qualifying hard-bounce DSN was recorded. |
| `unknown` | The remote server may have accepted the message, but MailForge could not determine the outcome safely. |
| `suppressed` | The recipient is blocked by a persisted suppression rule, where represented by the active schema. |

`delivery_attempts` and `delivery_status_events` preserve the history behind the current recipient state.

---

## Quick start with Docker Compose

The Compose environment is the recommended way to run a complete local demonstration. It routes outbound messages to **Mailpit**, not to public recipient MX servers.

### Prerequisites

- Git
- Docker Engine or Docker Desktop with the Docker Compose plugin
- OpenSSL
- A Bash-compatible shell for the commands below (Git Bash works on Windows)

Go 1.26.8 is required when building or running the Go commands directly on the host. The Docker image builds with the Go version declared in `go.mod`.

### 1. Clone the repository and create local configuration

```bash
git clone https://github.com/hardik-agarwal18/mailforge.git
cd mailforge

cp .env.example .env
mkdir -p secrets
```

Edit `.env` and replace every `REPLACE_WITH_...` placeholder with a unique value. Generate secrets with OpenSSL, for example:

```bash
openssl rand -hex 24   # PostgreSQL password
openssl rand -hex 24   # Redis password
openssl rand -hex 24   # Grafana administrator password
openssl rand -hex 24   # SMTP account password
openssl rand -hex 32   # VERP bounce HMAC secret
```

Keep `.env` and everything under `secrets/` private. Do not commit real credentials or private keys.

### 2. Generate a local TLS certificate

The authenticated submission process requires a certificate and private key, even for local development.

```bash
openssl req -x509 -newkey rsa:3072 -sha256 -nodes \
  -keyout secrets/smtp-key.pem \
  -out secrets/smtp-cert.pem \
  -days 365 \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
```

This self-signed certificate is for local testing. Configure your SMTP client to trust `secrets/smtp-cert.pem`, or use a certificate issued by a trusted CA in a real environment.

### 3. Build the application image

```bash
docker compose --env-file .env -f deployments/docker-compose.yml build
```

The multi-stage Dockerfile builds the Go commands into a shared image. The runtime uses a non-root user and includes the SQL migrations and Goose CLI.

### 4. Start dependencies and apply migrations

```bash
docker compose --env-file .env -f deployments/docker-compose.yml \
  up -d postgres redis mailpit

docker compose --env-file .env -f deployments/docker-compose.yml \
  --profile tools run --rm migrate
```

The migration job applies the ordered Goose migrations to the local Compose PostgreSQL database.

### 5. Start MailForge services and observability

```bash
docker compose --env-file .env -f deployments/docker-compose.yml \
  up -d smtp-submission outbox-publisher delivery-worker \
  prometheus grafana alertmanager
```

Check that the services are healthy:

```bash
docker compose --env-file .env -f deployments/docker-compose.yml ps
```

### 6. Create an SMTP AUTH account

Load the local environment in Git Bash so the example SMTP username, password, and sender address are available:

```bash
set -a
source .env
set +a
```

Create the credential. The password is passed through standard input rather than a command-line argument:

```bash
printf '%s\n' "$SMTP_PASSWORD" | \
  docker compose --env-file .env -f deployments/docker-compose.yml \
  exec -T smtp-submission /app/bin/smtp-user \
    --username "$SMTP_USERNAME" \
    --email "$SMTP_FROM"
```

Use a sender address authorized for this credential. To send from an additional domain, add it with `smtp-domain`, publish the generated TXT verification record, and verify DNS ownership before using it.

### 7. Submit a test message

Connect an SMTP client to:

| Setting | Value |
|---|---|
| Host | `localhost` |
| Port | `1587` |
| Security | STARTTLS required |
| Authentication | SMTP AUTH (`PLAIN` or `LOGIN`) |
| Username | `SMTP_USERNAME` from `.env` |
| Password | `SMTP_PASSWORD` from `.env` |
| Sender | The primary address or a verified sending domain authorized for the credential |

Trust the generated local certificate in your client. In this Compose configuration, the delivery worker sends outbound messages to Mailpit so the entire flow can be demonstrated without contacting real recipient mail servers.

### 8. Inspect the local services

| Service | URL / address | Purpose |
|---|---|---|
| SMTP submission | `localhost:1587` | Authenticated STARTTLS SMTP endpoint. |
| Mailpit | [http://127.0.0.1:8025](http://127.0.0.1:8025) | Inspect messages accepted by the local relay. |
| Prometheus | [http://127.0.0.1:9093](http://127.0.0.1:9093) | Query collected metrics. |
| Grafana | [http://127.0.0.1:13001](http://127.0.0.1:13001) | View provisioned dashboards. |
| Alertmanager | [http://127.0.0.1:9094](http://127.0.0.1:9094) | Inspect configured alert routing. |

The local Compose file binds these host ports to loopback. The SMTP injection listener and inbound bounce receiver are separate processes and are not part of the default Compose application trio.

### Stop the local stack

```bash
docker compose --env-file .env -f deployments/docker-compose.yml down
```

This stops the containers but retains their named data volumes. To delete local PostgreSQL, Redis, Prometheus, Grafana, and Alertmanager state as well, use `down -v` only when you intentionally want to destroy that data.

For the host-based `go run` workflow, service configuration, and recovery procedures, see [Operations](docs/operations.md) and [Docker deployment](docs/docker.md).

---

## Configuration

`.env.example` is the canonical reference for supported environment variables and sample local values. The table below highlights the settings most developers encounter first.

| Variable | Purpose |
|---|---|
| `DATABASE_URL` | PostgreSQL connection string. Required by database-backed processes. |
| `REDIS_URL` | Optional Redis TCP URL; when set, it takes precedence over `REDIS_ADDR` / `REDIS_PASSWORD`. Use `rediss://` for TLS. |
| `REDIS_ADDR`, `REDIS_PASSWORD` | Redis address and password for address-based configuration. |
| `SMTP_SUBMISSION_ADDR` | Authenticated submission listener address. |
| `SMTP_TLS_CERT_FILE`, `SMTP_TLS_KEY_FILE` | Certificate and private key required by SMTP submission. |
| `SMTP_MAX_CONNECTIONS`, `SMTP_MAX_RECIPIENTS` | Submission resource limits. |
| `SMTP_MAX_SUBMISSIONS_PER_ACCOUNT_PER_HOUR`, `SMTP_MAX_SUBMISSIONS_PER_IP_PER_HOUR` | Hourly submission quotas. Related recipient quotas are also available. |
| `DELIVERY_WORKER_CONCURRENCY` | Number of concurrent delivery workers in the process. |
| `DELIVERY_RETRY_INITIAL_DELAY`, `DELIVERY_RETRY_MAX_DELAY`, `DELIVERY_RETRY_MAX_QUEUE_AGE`, `DELIVERY_RETRY_MAX_ATTEMPTS` | Delivery retry policy. |
| `SMTP_RELAY_HOST`, `SMTP_RELAY_PORT`, `SMTP_RELAY_TLS_MODE` | Optional outbound relay configuration. When no relay is configured, the worker uses MX delivery. |
| `SMTP_DKIM_KEYSET_FILE` | DKIM keyset manifest for outbound signing and key rotation. |
| `SMTP_BOUNCE_DOMAIN`, `SMTP_BOUNCE_HMAC_SECRET` | Shared VERP domain and HMAC secret used by delivery workers and the bounce receiver. |
| `SMTP_BOUNCE_TRUSTED_PEERS` | Trusted source IPs/CIDRs required for a non-loopback DSN listener. |
| `METRICS_ADDR`, `SUBMISSION_METRICS_ADDR`, `OUTBOX_METRICS_ADDR` | Metrics listener addresses for the relevant processes. |

Use the same bounce domain and HMAC secret across all delivery workers and the DSN receiver. Keep the secret stable while outstanding VERP addresses may still receive reports.

---

## Running processes directly

For local development without the application containers, start the infrastructure services with Compose, load `.env` into each terminal, apply migrations with Goose, and run each long-lived process separately.

| Command | Responsibility |
|---|---|
| `go run ./cmd/smtp-submission` | Authenticated STARTTLS submission. |
| `go run ./cmd/outbox-publisher` | PostgreSQL outbox to Redis Streams publisher. |
| `go run ./cmd/delivery-worker` | Redis consumer and outbound delivery worker. |
| `go run ./cmd/smtp` | Unauthenticated loopback-only SMTP injection listener for trusted local testing. |
| `go run ./cmd/smtp-bounce` | Restricted inbound SMTP receiver for per-recipient DSNs. |

Run long-lived processes in separate terminals. Each process needs the environment variables and database/Redis access appropriate to its role. Do not expose the unauthenticated injection listener publicly.

### Operator and diagnostic commands

| Command | Purpose |
|---|---|
| `go run ./cmd/smtp-user --help` | Create an SMTP AUTH credential. |
| `go run ./cmd/smtp-domain --help` | Add, verify, list, or remove a credential's sending domains. |
| `go run ./cmd/delivery-status --help` | Inspect delivery and recipient status. |
| `go run ./cmd/delivery-reconcile --help` | Record an audited decision for an `unknown` recipient outcome. |
| `go run ./cmd/outbox-admin` | Inspect or replay dead outbox events; see command usage. |
| `go run ./cmd/dbcheck` | Check database connectivity and schema readiness. |
| `go run ./cmd/mxcheck --help` | Diagnose recipient-domain MX resolution. |
| `go run ./cmd/domain-authcheck --help` | Inspect SPF/DKIM/DMARC DNS configuration. |

Use `--help` for command-specific arguments. Reconciliation is deliberately restricted: an operator must provide an actor and reason, and a retry should only be authorized when evidence establishes that the remote server did not accept the message.

---

## Repository layout

```text
mailforge/
├── cmd/                     # SMTP servers, workers, CLIs, diagnostics, benchmarks
├── internal/
│   ├── message/             # Message intake, validation, persistence, quotas
│   ├── mimeparser/          # MIME and message-content parsing
│   ├── smtp/                # SMTP submission protocol and server
│   ├── smtpauth/            # Credentials and sending-domain authorization
│   ├── outbound/            # Outbound SMTP transport, MX and relay handling
│   ├── outbox/              # Durable outbox publishing and replay operations
│   ├── delivery/            # Workers, leases, retries, status, DSN processing
│   ├── dkimsign/            # DKIM signing and key management
│   ├── bounce/              # HMAC-protected VERP address generation
│   ├── bouncereceiver/      # Inbound DSN SMTP receiver
│   ├── dsn/                 # RFC 3464 DSN parser
│   └── observability/       # Prometheus metrics and database pool metrics
├── migrations/              # Ordered Goose PostgreSQL migrations
├── deployments/             # Docker Compose, Prometheus, Grafana, Alertmanager
├── docs/                    # Architecture, security, operations, testing, benchmarks
├── scripts/                 # Development, test, and benchmark automation
├── Dockerfile               # Multi-stage build for all command binaries
├── Makefile                 # Common developer and CI targets
├── go.mod
└── README.md
```

---

## Testing

MailForge has unit tests and opt-in integration tests. PostgreSQL and Redis integration tests **skip** when their test environment variables are not configured. Use disposable local test services only; never point integration tests at production databases or Redis instances.

### Common checks

```bash
# Format Go source
make fmt

# Static analysis
go vet ./...

# Unit tests plus any enabled integration tests
go test ./... -count=1

# Race checks for critical concurrent packages
go test -race -count=1 \
  ./internal/delivery ./internal/deliverybench ./internal/smtp

# Build every command
go build ./cmd/...
```

Run the full local CI-equivalent target with:

```bash
make ci
```

### Integration tests

`make test-integration` requires the following variables to point to dedicated test resources:

- `MAILFORGE_TEST_DATABASE_URL`
- `MAILFORGE_TEST_REDIS_ADDR`
- `REDIS_TEST_ADDR`

Set the corresponding passwords and Redis DB values where required. The detailed setup instructions, isolated schema behavior, and exact integration commands are documented in [Testing](docs/testing.md).

GitHub Actions provisions PostgreSQL and Redis service containers and supplies the integration environment variables. Its test step therefore exercises PostgreSQL and Redis integration paths rather than silently skipping them.

---

## Benchmarking

The repository includes an authenticated SMTP-to-delivery benchmark and automation for comparing worker concurrency. Benchmark traffic is restricted to reserved `.test` recipient domains and a local mock SMTP receiver; do not point benchmark traffic at public recipient domains or production MX servers.

The benchmark records workload parameters, submission latency, end-to-end delivery throughput and latency, recipient outcomes, and mock SMTP observations. The worker-scaling script can run configured worker concurrency profiles and collect supporting metrics and resource samples.

Start with:

- [Benchmarking guide](docs/benchmarking.md)
- [Worker-scaling automation](docs/worker-scaling-automation.md)

Report benchmark conditions alongside results. A throughput figure is meaningful only with the workload size, concurrency, message size, mock delay, machine, and actual worker configuration stated.

---

## Security and deployment considerations

The repository includes security controls, but the local Compose stack is for development and demonstrations. Before any public deployment, review [Security](docs/security.md) and implement an environment-specific threat model and deployment plan.

Important boundaries:

- Never commit `.env`, SMTP passwords, PostgreSQL/Redis credentials, TLS private keys, DKIM private keys, or VERP HMAC secrets.
- SMTP AUTH is only enabled after TLS is established. Use a valid certificate for any externally reachable submission endpoint.
- The unauthenticated `cmd/smtp` listener is intended for loopback-only trusted injection; do not expose it publicly.
- Keep PostgreSQL, Redis, metrics, Grafana, and Alertmanager on loopback or private networks with appropriate access controls.
- The sample Mailpit relay uses plaintext SMTP only on the local Docker network. Do not use that setting for untrusted network hops.
- A non-loopback DSN listener requires an explicit trusted peer allowlist and mutual TLS. Restrict access at the network layer as well.
- The VERP HMAC authenticates the bounce correlation token; it does not authenticate the DSN body. Treat DSN fields as untrusted input.
- Configure SPF, DKIM, and DMARC DNS records deliberately. `domain-authcheck` provides DNS diagnostics; it is not a full inbound SPF/DKIM/DMARC enforcement pipeline.
- SMTP acceptance by a next-hop server is not a guarantee of inbox placement.

---

## Documentation

| Document | Description |
|---|---|
| [Architecture](docs/architecture.md) | Component responsibilities, data model, delivery lifecycle, and consistency principles. |
| [Docker deployment](docs/docker.md) | Image build, Compose deployment, migrations, local SMTP testing, and managed service notes. |
| [Operations](docs/operations.md) | Process management, migrations, diagnostics, monitoring, and recovery playbooks. |
| [Security](docs/security.md) | Implemented controls, secret handling, network exposure, bounce security, and deployment checklist. |
| [Testing](docs/testing.md) | Unit, PostgreSQL, Redis, SMTP, race, and end-to-end test setup. |
| [Delivery reconciliation](docs/delivery-reconciliation.md) | Audited handling of ambiguous `unknown` delivery outcomes. |
| [Benchmarking](docs/benchmarking.md) | Repeatable authenticated SMTP and end-to-end delivery measurements. |
| [Worker scaling](docs/worker-scaling-automation.md) | Automated worker concurrency experiment and evidence collection. |
| [Project scope](docs/project-scope.md) | Current scope, explicit non-goals, and definition of done. |

---

## Scope and non-goals

The current project focuses on outbound submission and delivery reliability. The following are intentionally outside the current scope:

- A Gmail-like web frontend, inbox, or mailbox UI.
- IMAP or POP3 mailbox access and mailbox synchronization.
- A complete public inbound MX and mailbox-hosting platform.
- Full inbound SPF/DKIM/DMARC enforcement or aggregate DMARC report ingestion.
- Spam classification, antivirus scanning, or attachment sandboxing.
- Multi-region active-active operation or a Kubernetes operator.
- A general-purpose SaaS control plane, billing system, or customer-facing tenant management product.

See [Project scope](docs/project-scope.md) before proposing work that expands the project's boundaries.

## Contributing

Bug reports, focused fixes, tests, and documentation improvements are welcome. Before starting a substantial change:

1. Check the existing issues and project scope.
2. Keep changes focused on a clearly described behavior or defect.
3. Add or update tests for the behavior being changed, including failure and concurrency paths where relevant.
4. Run formatting, static analysis, tests, and build checks before opening a pull request.
5. Document operational or configuration changes when they affect setup, security, or recovery.

Suggested local validation:

```bash
make ci
```

For integration-sensitive changes, also run the relevant PostgreSQL/Redis integration tests with the dedicated test environment configured.

## License

There is currently no `LICENSE` file in this repository. Until a license is added, do not assume the code is licensed for reuse, modification, or redistribution.
