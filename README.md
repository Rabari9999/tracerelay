# TraceRelay

A self-hosted webhook delivery and debugging platform. TraceRelay receives signed JSON events, durably stores them in MariaDB, and runs concurrent Go workers that deliver events to preconfigured destinations. Failed attempts are recorded and retryable failures are retried. A browser dashboard lets an operator inspect the payload, see the delivery history and retry a failed event.

[Interactive browser demo](https://rabari9999.github.io/tracerelay/)

The public demo runs in the browser with synthetic events and simulated delivery failures. It does not use a hosted database. Run the self-hosted service below to exercise real persistence, HTTP delivery and retries.

Open an event and select **Download attempt history** to produce a JSON record for incident review. The export includes event identifiers, statuses and timings. It omits the webhook payload and raw error strings. The record identifies whether it came from simulation, a server sample, or the live operator dashboard.

## Why this exists

For example, a payment service reports a completed order but your backend is temporarily unavailable. TraceRelay can receive and store the event while that backend is down, try delivery again with increasing delays, and retain a record of failed attempts. Once the receiving service recovers, it can process the event.

A duplicate delivery can occur when a receiving service processes a request but the response is lost. TraceRelay provides a stable event identifier and deduplicates accepted upstream receipts. Receiving services must implement their own idempotent processing using that identifier.

## Architecture

```mermaid
flowchart LR
  Producer["GitHub / event producer"] -->|"signed POST"| API["Go ingest API"]
  API -->|"durable receipt"| DB[("MariaDB / InnoDB")]
  DB -->|"atomic claim + lease"| Worker["Concurrent delivery workers"]
  Worker -->|"signed HTTPS"| Destination["Configured destination"]
  Worker -->|"attempt record + next retry"| DB
  Dashboard["Browser dashboard"] -->|"authenticated API"| API
  API --> Metrics["Prometheus metrics endpoint"]
```

| Component | Implementation |
| --- | --- |
| Backend | Go standard library HTTP server, MariaDB driver |
| Queue | MariaDB transactions, unique event identity, row locking and leases |
| Frontend | Responsive HTML, CSS and JavaScript with live API mode |
| Delivery | HMAC signatures, bounded request time/body, disabled redirects, DNS/TCP/TLS timings |
| Operations | Docker Compose, Kubernetes Deployment template, GitHub Actions, Prometheus-format metrics |

## Run locally

Requirements: Docker with Compose. No external account or Bitcoin connection is involved.

```sh
cp .env.example .env
# Replace the example passwords and tokens with unique random values before starting.
docker compose up --build
```

Open http://localhost:8080, select **Connect local server**, and enter the admin token from your .env file. Send a test event with the temporary outage behavior. The controlled local receiver responds with HTTP 503 twice, then HTTP 204. Inspect the attempted deliveries as the queue moves from pending to retrying to delivered.

The service binds to loopback by default. To configure a real destination, set TRACERELAY_DESTINATION_URL to a public HTTPS endpoint and TRACERELAY_DELIVERY_SECRET to the shared HMAC secret. Its route name is primary.

### Read-only server sample

Set `TRACERELAY_PUBLIC_SAMPLE=true` in the environment of a dedicated demo instance. On first launch the app stores one synthetic event in MariaDB. A worker makes real HTTP requests to the bundled loopback receiver, which returns 503 twice and then 204. Visitors see the actual attempt history in the dashboard without an admin token. The public endpoint serves only that event, and creation, retry and operator event listings retain their existing authentication.

For a public demo, point a DNS name at a dedicated Docker host, open ports 80 and 443, and set `TRACERELAY_DEMO_HOST` to the hostname in the server's `.env` file. Start the dedicated stack with durable local volumes:

```sh
docker compose -p tracerelay-demo -f compose.yaml -f deploy/demo.compose.yaml up --build -d
```

Caddy provisions HTTPS and forwards read requests only for the dashboard, readiness and sample. MariaDB uses a named volume and has no host port. Operator APIs, metrics and ingest stay off the public proxy. Local admin access remains available at port 8080 on the VM loopback. The GitHub Pages dashboard offers the browser simulation.

For direct Go development with a running MariaDB instance, export TRACERELAY_DSN (including parseTime=true), TRACERELAY_ADMIN_TOKEN and TRACERELAY_INGEST_SECRET, then run:

```sh
go run ./cmd/tracerelay
```

## API

All operator endpoints require Authorization: Bearer <admin token>. The inbound webhook endpoint expects X-Hub-Signature-256 calculated over the raw request and identifies deliveries using X-GitHub-Delivery and X-GitHub-Event.

| Method | Path | Role |
| --- | --- | --- |
| GET | /health | MariaDB readiness |
| GET | /live | HTTP process liveness |
| POST | /api/ingest/{source}/{destination} | Signed GitHub-style webhook receipt |
| POST | /api/events | Create an operator test event |
| GET | /api/events | Search and paginate event summaries without payloads |
| GET | /api/events/{id} | Event detail and attempt history |
| POST | /api/events/{id}/retry | Requeue a failed event |
| GET | /api/stats | Delivery counts by status. With `include=queue`, return `counts` and a `queue` snapshot |
| GET | /metrics | Prometheus exposition |

Example operator test request (replace the token):

```sh
curl http://localhost:8080/api/events \
  -H 'Authorization: Bearer YOUR_TOKEN' \
  -H 'Content-Type: application/json' \
  -d '{"source":"test","event_id":"payment-42","kind":"payment.succeeded","destination":"demo","payload":{"order":42,"failures":2}}'
```

A new event receives 202 after persistence, a matching duplicate receives 200, and reuse of an identifier with a different payload receives 409. Outbound requests include `X-TraceRelay-Event`, `X-TraceRelay-Attempt`, `X-TraceRelay-Timestamp`, and `X-TraceRelay-Signature` (HMAC-SHA256 of the request body). Consumers should verify the signature and deduplicate by event ID. API responses include `X-Request-Id` correlation IDs (echoed when valid or freshly generated) along with `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`.

The list endpoint accepts `status`, case-insensitive `q`, and `limit` (1–100). Pass the response's `X-Next-Cursor` header as `before` to fetch older results. Cursor pagination keeps newly inserted records from shifting the next page. Live dashboard search uses the server and reaches events beyond the first page.

The authenticated metrics endpoint reports event status counts plus `tracerelay_queue_ready`, `tracerelay_queue_oldest_ready_seconds`, and `tracerelay_queue_expired_leases`. The first two describe due work only. Scheduled retries stay outside the ready backlog until their scheduled time. A growing oldest-ready age indicates that due work is waiting for a claim.

The connected operator dashboard shows the same queue values. Use **Oldest waiting** to distinguish a busy queue that is clearing promptly from a queue where due events are getting stuck.

Compose waits on `/health` before reporting the app healthy. Kubernetes uses the database-backed endpoint for readiness and `/live` for liveness, so a database outage removes the app from service until recovery without restarting a responsive HTTP process.

## Reliability and security details

- Four workers claim rows using a transaction and SELECT FOR UPDATE SKIP LOCKED. Each claim has a 30-second lease and an attempt identifier. The attempt identifier prevents a worker whose lease expired from recording a stale completion.
- Successful 2xx responses complete delivery. HTTP 408, 429, server errors and connection errors trigger bounded exponential backoff with jitter. Valid `Retry-After` values can extend that delay up to 15 minutes. Other responses go to failed state. Manual retry provides five new attempts.
- Requests have a 256 KiB limit, an eight-second delivery timeout and bounded response reads. Configured outbound destinations use HTTPS with certificate verification and redirects disabled. The dialer rejects private and shared IP ranges and connects to the resolved IP to prevent re-resolution.
- A controlled loopback fixture is the only HTTP destination. Public demo runs entirely on client-side synthetic data. Keep secrets server-side and enable TLS at an ingress for remote service operation.
- Delivery can be duplicated in the response-loss window; it is an at-least-once attempt model with finite retry budgets, and does not guarantee eventual delivery after repeated failure.
- Current version assumes a single trusted operator. Multi-tenant access, per-source signing keys, retention quotas, rate limits, backup automation and a hardened production ingress remain deployment work. Do not expose this service to untrusted public traffic.

## Tests

```sh
go test -race ./...
go vet ./...
```

Integration tests run against an isolated MariaDB database when TRACERELAY_TEST_DSN is set. They exercise duplicate receipt, conflicting receipt, concurrent worker claims, delayed retry, expired lease recovery, stale completion and manual retry. The CI workflow starts MariaDB and runs these tests. Unit tests exercise HMAC verification, HTTP delivery status classification, redirect blocking and retry delay limits.

Run `bash scripts/smoke-compose.sh` with Docker, jq, OpenSSL and ports 8080, 18080 and 18443 free. It builds an isolated Compose stack and checks the read-only proxy, real delivery retry history, app restart, and readiness recovery after a database outage. Its containers and database are removed afterward. CI runs the smoke test on every change.

## Kubernetes

The included deployment uses two Go application replicas sharing an externally provisioned MariaDB database. Build the image as tracerelay:local and load it into your local cluster. Create a Secret named tracerelay-config with TRACERELAY_DSN, TRACERELAY_ADMIN_TOKEN and TRACERELAY_INGEST_SECRET (plus optional destination settings) before applying deploy/kubernetes.yaml. Then access via kubectl port-forward service/tracerelay 8080:8080. The YAML is a development template and deliberately omits a public ingress.

## Development provenance

This project was developed with AI assistance. The implementation and tests are reviewable in the repository, and the public demo clearly distinguishes simulated delivery from real HTTP delivery. No production-scale load or user-adoption claim is made. See the test suite and CI for executable evidence.

MIT License.
