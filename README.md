# Ackhaven

Ackhaven is a self-hosted HTTP webhook relay written in Go. In queue mode it commits the original request body and a delivery record for each matching destination to SQLite before acknowledging the sender. Workers resume pending deliveries after a restart. In passthrough mode the sender waits for the primary receiver’s HTTP response.

<picture>
  <source media="(max-width: 600px)" srcset="docs/images/webhook-relay-cover-mobile.webp">
  <img src="docs/images/webhook-relay-cover.webp" alt="Webshop → Ackhaven → warehouse. The shop sends order.created for order #1042. Ackhaven queues the event, acknowledges the shop and sends a signed POST. The warehouse app creates pick list #1042.">
</picture>

The webshop gets `200 OK` as soon as Ackhaven stores its `order.created` webhook. A worker then sends a signed `POST` to the warehouse app, where order #1042 becomes a pick list.

## Run locally with Docker Compose

This example starts with a fresh checkout and an empty data volume. The host keeps the signing secret and a separate, randomly generated database encryption key in a private `.env`. The configuration mounted into the container contains environment-variable references and must be readable by UID 65532. It deliberately points the `ci` source at a closed port inside the container so you can observe a durable acknowledgement while the receiver is offline. To exercise successful delivery, put a test receiver’s URL in `target` before the first start.

```sh
CI_WEBHOOK_TOKEN=$(openssl rand -hex 32)
(umask 077 && cat > .env <<EOF
RELAY_SECRET=$(openssl rand -hex 32)
DATABASE_ENCRYPTION_KEY=$(openssl rand -hex 32)
CI_WEBHOOK_TOKEN=$CI_WEBHOOK_TOKEN
PUBLIC_BASE_URL=http://localhost:8080
EOF
)

install -m 0644 docker/config.default.yaml config.yaml
cat >> config.yaml <<'YAML'
sources:
  - name: ci
    mode: queue
    methods: [POST]
    target: http://127.0.0.1:1/builds
    id_header: X-Delivery-ID
    verify_type: token
    verify_header: X-Webhook-Token
    verify_secret: ${CI_WEBHOOK_TOKEN}
YAML

docker compose up --build --wait
```

From the same shell, send one event twice with the same provider ID.

```sh
for attempt in 1 2; do
  curl -fsS http://localhost:8080/in/ci \
    -H "X-Webhook-Token: $CI_WEBHOOK_TOKEN" \
    -H 'X-Delivery-ID: build-417' \
    -H 'Content-Type: application/json' \
    --data-binary '{"event":"build.finished","build_id":417}'
  printf '\n'
done
```

```jsonl
{"ok":true,"event_id":"build-417","duplicate":false}
{"ok":true,"event_id":"build-417","duplicate":true}
```

With the closed-port target, `docker compose exec relay /relay pending` shows one row for `build-417`. Its attempt count, next retry and last error identify the downstream failure. `GET /health` still returns `200` while the database is writable and disk space is sufficient. Monitor its `pending` and `oldest_age_seconds` fields for delivery lag.

### Admin access and configuration

Run `docker compose run --rm relay hash-password`, add the printed single-quoted `ADMIN_PASSWORD_HASH=…` assignment to `.env`, then run `docker compose up -d`. Sign in as `admin` on port `8081`. The hash bootstraps the first account and enables the admin listener. YAML sources seed an empty database once. Edit destinations under **Sources** and inspect delivery attempts under **Events**. [Local admin](http://localhost:8081) · [Configuration reference](config.example.yaml) · [Environment variables](.env.example)

<details>
<summary>Admin overview with delivery charts and a delayed queue</summary>

<picture>
  <source media="(max-width: 600px)" srcset="docs/images/admin-overview-mobile.png">
  <img src="docs/images/admin-overview.png" alt="Hourly charts show delivery volume and delay. Four warehouse deliveries are pending, and the catalog source needs sender verification.">
</picture>

</details>

## Delivery semantics

The diagrams follow `build-417` with two configured receivers. The build index returns `503` until it recovers. The audit receiver accepts its copy immediately.

<picture>
  <source media="(max-width: 600px)" srcset="docs/images/webhook-relay-mobile.svg">
  <img src="docs/images/webhook-relay.svg" alt="Queue mode sequence. A CI sender posts to /in/ci. Ackhaven commits the event to SQLite and returns 200 OK. A worker signs a separate POST to /builds. The build index returns 503 and its delivery remains pending.">
</picture>

| | Queue | Passthrough |
|---|---|---|
| Sender response | `200` with event ID and duplicate flag after commit, or a per-source fixed status, content type and body | Primary receiver’s status, content type and body. A connection failure before the response returns `502`. |
| Delivery | One stored row per matching destination, committed in one transaction | One synchronous request to the primary destination, with no queue or automatic retry |
| Default timeout | 15 s per outbound attempt | 30 s for the upstream request |

The supplied configuration requires sender verification by default. Each source can validate a token in a header or an HMAC-SHA256 signature over the raw body (hex or base64). An invalid credential returns `401`. A source missing required verification returns `403`.

For a sender that cannot authenticate, open **Sources → Manage → Sender verification → Type**, select **Allow unsigned webhooks**, and save. Anyone who knows that source’s URL or an alias can submit events to it. Other sources keep their own verification settings. For a new source seeded from YAML, use `verify_type: none`.

**Routing and ordering.** A queue source can read its event type from a JSON field such as `event` or a header such as `header:X-Event-Type`. JSON type extraction reads bodies up to 2 MiB. For larger bodies, use a header to route by type. Each destination has its own filter and queue. An empty filter matches every type. If no filter matches, Ackhaven acknowledges the event and keeps a rejected row. At the default concurrency of one, a delivery waiting for a retry holds later events for that destination. A final rejection releases the queue. Raising concurrency allows out-of-order delivery.

**Events** shows one row per incoming queue webhook. The totals above the filters count matching webhooks, delivery records and their statuses across all result pages. Acknowledged rejections appear separately from open rejections. Click a webhook to see its received body, stored headers and deliveries together. The arrow expands delivery status, attempts and errors inline. Open a delivery number to replay it to that destination. **Time to first send** shows the milliseconds from the arrival of the webhook at the relay to the first write of outgoing HTTP headers for each destination. Retries and replays keep the original measurement. Deliveries received before v0.2.2 show “Not recorded”.

**Overview** charts delivery volume and delay for the last 24 hours. **Statistics** opens with delivery records, success among finished deliveries, pending deliveries and open rejections for today, 7 days or 30 days. The volume chart groups records by receipt time.

**Destination performance** ranks receivers by retries and average delivery delay. Compare the delivery delay and destination response time charts to see where time is spent. Select a bar for exact values. **Peak traffic** shows the busiest second and minute. **Peak queue pressure** shows sampled highs for the backlog, slot waits and retries. The simultaneous intake peak covers the time since the relay started. Expand **Detailed breakdowns** for hourly, daily and source-level figures.

**Queue now** refreshes every five seconds while the page is visible, independently of the selected period. Open **Queue** for wait reasons and counts per destination. Select individual deliveries or all displayed rows, choose **Remove selected**, then confirm the delivery numbers. Each removed delivery appears as rejected in **Events**. Filter **Events** by **rejected** and choose **Acknowledge rejection** beside a delivery to exclude it from dashboard and API statistics. **Undo acknowledgement** includes it again.

**Stats API.** Set a dedicated `STATS_API_TOKEN` in the Portainer stack environment and redeploy. Development tools can then read `GET /api/stats?days=7` on the private admin port (default `8081`) with a bearer token. The response includes delivery counts, daily totals, response times, current queue pressure and the version shown in the admin header. Its `performance` object includes the same peaks and destination metrics, with numeric identifiers for destinations. [Setup and curl example](docs/operator-guide.md#read-live-statistics-from-a-development-machine)

<picture>
  <source media="(max-width: 600px)" srcset="docs/images/destination-queues-mobile.svg">
  <img src="docs/images/destination-queues.svg" alt="The build.finished event matches both the build.* route and the unfiltered audit route. The build index returns 503 and remains pending. The audit receiver returns 204 and its row is delivered.">
</picture>

**Retries.** A receiver’s `2xx` marks its row delivered. By default `400`, `401`, `403`, `410` and `422` mark it rejected. Ackhaven retries transport errors and other HTTP statuses, including redirects. The default delays are 1 min, 5 min, 30 min, then 1 h for each subsequent failure.

<picture>
  <source media="(max-width: 600px)" srcset="docs/images/retry-timeline-mobile.svg">
  <img src="docs/images/retry-timeline.svg" alt="Delivery trace for build-417. Three consecutive 503 responses schedule waits of 1, 5 and 30 minutes. Attempt four receives 204 and completes the delivery.">
</picture>

**Idempotency and signatures.** In queue mode, set `id_header` to a stable provider ID. With the same routing configuration, a repeat submission is recognized while its delivery row is retained. The primary destination receives the provider ID. Additional destinations receive it with a `#e<endpoint-id>` suffix. Cleanup uses the original receipt time and, by default, removes completed or rejected rows older than 30 days. Without that header value, Ackhaven generates a new ID per request. A receiver can still see the same delivery twice if it commits a change and the response is lost. Verify `X-Relay-Signature-V2`, the expected source and the `delivery` mode, then commit the idempotency key and business update in one transaction. The signature covers the method, destination authority, raw request URI, relay metadata and body digest. [Receiver integration](docs/operator-guide.md#integrate-a-receiver) · [PHP verifier](docs/verify-delivery.php)

**Capacity.** Defaults allow a 20 MiB request body, 256 MiB of pending data per source and 1 GiB across sources. Fan-out charges pending bytes per destination. On intake, source saturation returns `429`, and shared saturation or the disk reserve returns `503`. Honor `Retry-After` and reuse the sender’s event ID. [Queue limits and troubleshooting](docs/operator-guide.md#when-something-is-waiting)

## Deploy behind Traefik

In a Portainer Git stack, set **Compose path** to `docker-compose.portainer.yml`. Under **Additional paths → Add file**, enter `docker-compose.traefik.yml`. Keep the same stack name and encryption and signing keys when redeploying an existing instance.

For admin access, enter the 60-character bcrypt hash in the stack variable `ADMIN_PASSWORD_HASH`. If Ackhaven reports an invalid hash and the container received fewer than 60 characters, Portainer or Compose may have expanded part of the value. In the Portainer value field, start from the original hash, replace each `$` with `$$`, and redeploy. A hash beginning with `$2y$12$` then starts with `$$2y$$12$$` in Portainer. The container should receive 60 characters.

Set the following stack environment variables to match your existing Traefik Docker provider.

| Variable | Value |
|---|---|
| `TRAEFIK_HOST` | Public DNS hostname for webhooks, for example `hooks.example.org`. The overlay sets the relay's public URL to `https://` plus this hostname. |
| `TRAEFIK_NETWORK` | Exact name of the existing Docker network attached to Traefik. Defaults to `proxy`. |
| `TRAEFIK_ENTRYPOINT` | Traefik's HTTPS entry point. Defaults to `websecure`. |
| `TRAEFIK_CERTRESOLVER` | Set this if your routers specify an ACME resolver. Use the same name as your other HTTPS routers. |

Deploy the stack. Traefik forwards `/in/…` over the shared Docker network to container port `8080`, so a service already using host port `8080` can keep running. Open `http://<server-ip>:8081` for the admin interface. The stack publishes this port on all IPv4 interfaces by default. Set `ADMIN_BIND_IP` to select a host address or `ADMIN_PORT` to change the host port. For command-line deployments, put the same variables in `.env` and run `docker compose -f docker-compose.yml -f docker-compose.traefik.yml up -d`. If receivers need the original client IP, have Traefik strip untrusted client-IP headers and add Traefik’s peer address to `trusted_proxies` in Ackhaven. [Traefik Docker labels](https://doc.traefik.io/traefik/reference/routing-configuration/other-providers/docker/)

Run one Ackhaven instance per local SQLite volume. The supplied configuration requires AES-256-XTS encryption for the entire database and its rollback journal. Keep the database key and the signing secret in a separate secret store. Upgrading a plaintext queue requires a one-time offline copy. [Encryption and migration](docs/production.md#database-encryption) · [Production deployment and recovery](docs/production.md) · [Operator guide](docs/operator-guide.md) · [Portainer stack](docker-compose.portainer.yml)

## Development

The integration suite uses temporary SQLite databases and local HTTP listeners. The module declares the minimum Go version and the suggested toolchain. [go.mod](go.mod)

```sh
go build -o relay ./cmd/relay
go vet ./...
go test -race ./...
```

[MIT License](LICENSE)
