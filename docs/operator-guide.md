# Operator guide

Use this guide to diagnose a delivery, size a queue, connect a receiver or manage accounts. For the initial installation, follow the [Docker Compose quickstart](../README.md#run-locally-with-docker-compose).

## Read the delivery status

- In **Events**, click a webhook to see its received body, stored headers and all retained deliveries on one page. The arrow shows the same destinations inline. A status or error filter selects webhooks with a matching delivery. Open a delivery number to replay to that destination.
- **Queue** shows the destination, next attempt and latest failure. Select **Remove from queue** for one delivery or tick rows and choose **Remove selected**. The header checkbox selects all displayed deliveries (up to 200). Confirm the delivery numbers to stop future retries for the selected rows still pending. A request already in progress can still finish. The rejected record remains in **Events** until retention removes it. By default, 400, 401, 403, 410 and 422 are final rejections. Other non-2xx statuses, including redirects, are retried. Set the final destination URL because redirects are not followed.
- **Sources** controls allowed methods, sender verification, aliases and destinations. In queue mode each matching destination gets its own delivery row. Choose an event type from a header or JSON field and optionally filter routes, for example `orders.*`. Unmatched events are retained as rejected rows. Replay skips filtered rows and rows whose source or destination has been removed.
- **Ordering** is strict within a destination at concurrency 1. Raising concurrency (up to 20) trades ordering for throughput. When you return to one worker, active parallel attempts finish before serial delivery resumes. Pausing holds queued deliveries. Disable a passthrough source to stop forwarding.
- **Queue now** samples the workers and pending delivery rows every five seconds in a visible tab. Clear **Live (5 s)** to pause, or use **Refresh** to reload manually. Selections follow delivery numbers when new rows appear. **Waiting for endpoint slot** counts due deliveries behind a destination with all its configured slots assigned. **Waiting for global slot** counts assignments waiting for one of the relay’s eight shared slots. **Retry scheduled** counts deliveries with a future attempt time. **Held by queue** covers due deliveries behind an older retry, an unreachable destination, a paused source or a disabled route. Open **Queue** for destination totals and individual delivery states. Totals include rows beyond the first 200 listed.
- **Overview** plots delivery volume and delay by receipt hour. **Statistics** adds destination response times. Select today for hourly bars, or 7 or 30 days for daily bars. Select a bar or focus it and use the arrow keys to inspect values. One request sent to two destinations contributes two delivery records. Timing charts use completed deliveries. On a rejected delivery, **Acknowledge rejection** excludes that row from counts, charts and the success rate. **Undo acknowledgement** includes it again. Replaying a delivery also clears its acknowledgement.
- **Testing, mirroring and manual delivery** can make real HTTP requests. A queued test event has one delivery attempt. A mirror copies queue submissions to an additional destination for a limited time. Passthrough mirrors GET requests only. Mirrors omit common credential headers and the source’s verification header. Bodies, query strings and custom fields can still contain secrets or personal data. Use a separate `MIRROR_SECRET` and disable business side effects at the mirror. Manual sending is available only for exact hosts configured in `debug_allowed_hosts`. The audit log records administrative actions.

## Read live statistics from a development machine

Generate a separate token with `openssl rand -hex 32`. Put the value in **Stacks → your stack → Environment variables → STATS_API_TOKEN** and redeploy. For local Compose, put it in the private `.env` file. The API requires the admin listener. An empty token disables the route.

Connect through your private network or forward the admin port with SSH. For a tunnel, leave this command running in a separate terminal, replacing `user@server` with your SSH destination.

```sh
ssh -N -L 127.0.0.1:18081:127.0.0.1:8081 user@server
```

Set `STATS_API_TOKEN` in the development tool’s local environment using your secret store. Run this with the tunnel open.

```sh
export ACKHAVEN_ADMIN_URL=http://127.0.0.1:18081
curl -fsS -H "Authorization: Bearer $STATS_API_TOKEN" "$ACKHAVEN_ADMIN_URL/api/stats?days=7"
```

The token grants read access to aggregate statistics on the admin listener. The public Traefik route serves webhooks. Rotate the token by replacing it in both environments and redeploying the stack.

| JSON field | Meaning |
|---|---|
| `sampled_at`, `period_start`, `days` | Server timestamp and reporting period in local calendar days. Use 1 (today), 7 (default) or 30. |
| `version`, `build_id` | Application version and Docker source fingerprint, also shown in the admin header. Standalone Go builds can have an empty build ID. |
| `totals`, `daily` | Delivery records by receipt date, newest day first. Includes attempts, average and maximum delivery delay (seconds) and destination response time (milliseconds). Acknowledged rejections are excluded. History is subject to `keep_days`. |
| `hourly` | Included with `days=1`. Receipt counts and timing for each hour with activity today, newest first. `hour_unix` gives the start of the hour in Unix seconds. |
| `queue` | Current pending count and oldest age, global slot usage, deliveries waiting for endpoint or global slots, scheduled retries, held and ready deliveries. Queue counts span all receipt dates. |

To inspect peaks and delays for the last seven calendar days, use the same credentials and private connection.

```sh
curl -fsS -H "Authorization: Bearer $STATS_API_TOKEN" "$ACKHAVEN_ADMIN_URL/api/stats?days=7" | jq '.performance'
```

| Field in `performance` | What it measures |
|---|---|
| `traffic_peaks` | Busiest second and clock minute for distinct stored queue webhooks, and busiest second for delivery records. Fan-out counts once per webhook. Sender retries deduplicated at intake add no records. A receipt with at least one unacknowledged row counts once. Peaks use the retained history, including history from before this upgrade. |
| `intake_since_start` | Current, configured maximum and highest simultaneous requests occupying intake slots in this process, including passthrough. Waiting connections have yet to acquire a slot. The peak and its first timestamp reset on restart. |
| `queue_peaks` | Highest observed pending count, active delivery slots, waits for endpoint or global slots, scheduled retries, held deliveries and oldest pending age. The enabled admin service records a sample every 30 seconds in the background. Samples preserve the queue load observed at that time, even if a delivery is acknowledged or replayed later. They survive restarts and expire with `keep_days`. The first and last sample and the sample count show coverage. Short spikes and downtime can fall between observations. |
| `destinations` | Up to ten destinations, ranked by retry attempts, then average delay. Each row has numeric source and endpoint IDs, delivery counts, recorded attempts beyond the first and averages for successful deliveries. Endpoint ID zero identifies a primary destination. An unavailable timing average is `null`. Administrators can match IDs to names on the Statistics page. |

Peak timestamps use Unix seconds. Ties keep the first occurrence. A zero peak has no timestamp. Endpoint-slot waits point to a destination’s concurrency limit. Global-slot waits show competition for the relay’s shared delivery pool. Compare the destination’s response time with its receipt-to-delivery delay and retry count to see whether waiting or repeated attempts account for the longer delay.

A missing or incorrect bearer token returns `401`, an unsupported period returns `400`, and a disabled route returns `404`.

## When something is waiting

**Stalled** appears on an enabled, unpaused source once its oldest pending delivery has waited at least `alert_after_seconds` (default 900 seconds). Retries continue on their normal schedule.

| What you see | First check | What to do |
|---|---|---|
| A source shows **Verification required** | Intake returns 403 until the source has sender verification. | Follow the status link and configure the provider’s token or HMAC signature. |
| A source is delayed | Follow **View queue** from the source’s delay alert and inspect the oldest row and its last error. | After recovery, check the source and delivery count on the retry button before using it. |
| A delivery was rejected | Open the event and read the status and destination response. | Correct the receiver or source settings. **Replay event** shows the current status and destination before confirmation. Confirm only when the receiver can safely repeat the request. |
| An event is filtered | Open its detail and inspect the event type. | Review source filters for future events. An unmatched event has no eligible destination to replay. |
| The sender received 429 | Check the named source’s pending backlog and slow requests. | Restore its destination and retry with the same delivery ID after the indicated delay. |
| The sender received 503 | Read the response and check disk space, shared capacity and recent route changes. In passthrough mode the destination can also return 503. | Retry with the same sender ID. Honor `Retry-After` when present. If a selected destination disappears during queue admission, Ackhaven rolls back the batch and returns 503. |
| A viewer needs operational controls | Sign in as an administrator and open **Users**. | Grant administrator access only to operators who need to change the relay. |

**Burst handling.** The public HTTP listener accepts up to 64 simultaneous connections. By default four webhook handlers at a time read and process bodies (`max_active_receives`). A single source can use up to half the receive slots rounded up (two with the defaults). Other requests wait with their body unread for up to ten seconds. If the source stays busy, Ackhaven returns 429. If all shared slots remain occupied, Ackhaven returns 503. Both responses include a retry delay. A slot stays occupied through a passthrough response or a queue commit. Keep a proxy in front to buffer short bursts and set its timeouts with this behavior in mind.

**Capacity.** The default single body limit is 20 MiB. Four active requests can therefore hold up to 80 MiB of raw incoming payload, plus Go allocations, headers, parsing and other work. Up to eight queued deliveries can load bodies concurrently across all destinations. Optional mirrors share an estimated 64 MiB retention budget. When that fills, a mirror copy can be dropped without affecting its real delivery. These are workload controls, not a process memory guarantee.

By default, public intake admits new events up to 256 MiB of pending delivery data per source and 1 GiB across all sources. Replaying a stored event also contributes to pending usage. Adjust `max_source_pending_bytes` and `max_pending_bytes` to fit the volume and expected outage. Each destination counts separately. A full source queue returns 429, and a full shared queue returns 503. Senders can retry with the same event ID after the indicated delay. Completing or rejecting a delivery releases its pending allowance. Completed history still occupies disk until retention removes it.

Before committing queued events, Ackhaven checks available space for *all* matching destinations, an estimate of SQLite pages and journal overhead, and a 200 MiB free-space reserve. Keep the data volume local, monitor it, and leave additional room for backups and unrelated writers. If traffic keeps arriving faster than the target can process it, pending events accumulate on disk regardless of database engine.

**SQLite or PostgreSQL?** For one Ackhaven instance on local storage, use the built-in SQLite database. Measure time to acknowledge writes and oldest-pending age separately from destination response time. Consider a client/server database when multiple relay hosts must write concurrently or measurements show the writer is the bottleneck. A shared network filesystem is not a supported substitute. Ackhaven currently implements SQLite only.

## Integrate a receiver

Ackhaven forwards the original body and appends the incoming subpath and query to the configured target. It adds headers including `X-Relay-Source`, `X-Relay-Event-Id`, `X-Relay-Received-At`, `X-Relay-Attempt` and `X-Relay-Signature`. A mirror or debug send also carries its corresponding mode header.

For new receivers, require `X-Relay-Signature-V2`, the expected source and the `delivery` mode. Ackhaven signs the method, destination authority, raw request URI, delivery metadata and body digest. The [PHP receiver example](verify-delivery.php) shows the exact field order, byte encoding and constant-time verification. Set `HOOKS_EXPECTED_SOURCE` to the configured source name. Configure your receiver’s proxy to preserve Host and the original request URI. Validate allowed event types and JSON fields before applying business actions, bind database parameters and escape text for its output context. Implement the business transaction before enabling this route. The example returns 501 after successful verification until you do so.

For an existing receiver, deploy Ackhaven first, then switch the receiver to require the v2 signature. Ackhaven also sends the legacy `X-Relay-Signature` over the ID and body so existing integrations can continue during migration. Separately verify the **original provider** at the relay or before performing business actions in your receiver. Use distinct headers for token verification, event ID and event type. Ackhaven rejects overlapping token headers when configuring a source and omits them from new event metadata for existing sources. On upgrade, inspect any source that used its token header for an event ID or event type. Assign separate headers, rotate that provider token, and restrict access to historical events, logs and backups that may contain it.

Design the receiver for repeated deliveries. Commit the idempotency record and the business update together. If the response is lost after processing, a retry should return success without repeating the action.

The supplied container and example configurations set `require_source_verification: true`. A source with an empty verification type inherits that setting and returns 403 before Ackhaven reads its body. When the setting is false, an empty verification type allows unsigned requests. Token and HMAC sources always validate their credentials.

For a provider that cannot authenticate, edit its source and select **Sender verification → Type → Allow unsigned webhooks**. This explicit choice (`verify_type: none` for a YAML seed) allows requests to the source and its aliases from anyone who knows the URL. Select **Installation default** to remove the exception. For a provider with an incompatible signature format, a trusted gateway can verify its signature before forwarding to Ackhaven.

## Admin accounts and access

On first startup with an empty users table, Ackhaven creates the local `admin` account from `ADMIN_PASSWORD_HASH`. Keep that environment setting configured to enable the admin listener. After bootstrap, changing the environment hash does **not** overwrite any database password. On upgrade from password-only login, use `admin` and your previous password. Existing anonymous sessions must sign in again.

In **Users**, create a named account for each operator. **Administrators** can manage sources, events, accounts and delivery actions. **Viewers** see aggregate Overview and Statistics only. New account passwords must be 12–72 bytes. Resetting a password, changing a role or disabling an account invalidates that account’s sessions. At least one administrator must remain enabled.

If locked out, run this from a trusted interactive terminal on the server:

```sh
docker compose exec relay /relay reset-admin --username=admin
```

This re-enables the existing administrator, prompts twice for a new password without echo and revokes their sessions. Protect access to the database volume and Docker host accordingly.

## Deploy and operate

Follow the [production deployment and recovery guide](production.md) for staging verification, monitoring, upgrades and rollback.

**Networking.** The base Compose files publish the webhook listener on host loopback. On the host, configure an HTTPS reverse proxy to forward only `/in/*` to `127.0.0.1:8080`. Monitor `/health` from the host or private network. If your proxy runs in a container, connect it to the relay’s private Docker network and use `relay:8080` as its upstream. Set `public_base_url` to the external HTTPS origin. Confirm that your provider’s signature or token is verified before accepting live webhooks. Trust only proxies you administer through `trusted_proxies`.

The Portainer stacks and the Traefik override publish the admin interface at `http://<server-ip>:8081` on all IPv4 interfaces. For SSH-only access through the published port, set `ADMIN_BIND_IP=127.0.0.1` and open a tunnel from your computer:

```sh
ssh -L 8081:127.0.0.1:8081 user@relay-host
```

**Storage.** Mount a local persistent volume at `/data`. The container runs as UID 65532. The supplied configuration uses an encrypted SQLite database and encrypted rollback journal. Legacy plaintext installations use WAL. Configure request limits at the proxy and monitor free disk space. Pending deliveries survive restarts. Completed and rejected events are cleaned up according to `keep_days`.

**Backup and restore.** Stop the container, back up the entire volume, and restart it. Keep the database key in a secret store separate from the backup. The encrypted queue requires its original database key to open. See [database encryption and migration](production.md#database-encryption). Restore the volume with write access for UID 65532 and test it with destinations isolated before enabling live deliveries.

**Portainer.** Create a repository stack using [docker-compose.portainer.yml](../docker-compose.portainer.yml). Set `DATABASE_ENCRYPTION_KEY`, `RELAY_SECRET`, `ADMIN_PASSWORD_HASH` and `PUBLIC_BASE_URL` as stack environment variables. See the [Portainer and Traefik instructions](../README.md#deploy-behind-traefik) if the container receives a truncated bcrypt hash. The image includes a [default configuration](../docker/config.default.yaml). Mount your own file at `/etc/relay/config.yaml` for additional settings.

| Command inside the container | Purpose |
|---|---|
| `/relay status`, `/relay pending` | Inspect counts, the oldest pending event and recent errors. |
| `/relay sources`, `/relay check-config` | Inspect sources or validate configuration. |
| `/relay retry-now` | Make pending events due after a destination recovers. |
| `/relay replay --id=N` | Requeue a stored event. Check the destination currently configured for that row. The CLI requeues it immediately. |
| `/relay reject --id=N` | Stop retrying an individual pending event. |
| `/relay send --id=N --to=URL` | Send a debug copy to an allowed host. |

Run these with `docker compose exec relay`, for example `docker compose exec relay /relay status`. See [config.example.yaml](../config.example.yaml) and [.env.example](../.env.example) for settings. YAML sources seed a new installation. Subsequent source changes are stored in the database.
