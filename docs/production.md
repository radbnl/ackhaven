# Production deployment

Run one relay instance per local SQLite volume. Use a dedicated hostname for webhooks and keep the admin port behind SSH or a private network. The Compose service runs as UID 65532 with a read-only root filesystem, a writable data volume and rotating container logs.

When moving an existing deployment to a checkout named `ackhaven`, set `COMPOSE_PROJECT_NAME` to its original Compose project name so Compose reuses the existing `relay-data` volume.

The server takes an exclusive delivery lock next to the queue database. A second server using that volume exits before it starts delivery workers. CLI commands can still read and update the database. Leave the `.serve-lock` file in place while Ackhaven is running. The operating system releases the lock after a crash.

## Rehearse a signed delivery

Run this integration test in an environment that permits local TCP listeners. It uses temporary data and a TLS reverse proxy, exercises a destination outage, restarts Ackhaven on the same volume and checks that every signed event reaches the receiver after recovery. The small test quota deliberately causes some senders to retry.

```sh
go test -race -v -count=1 -run '^TestSignedBurstSurvivesRestartAndReceiverRetry$' ./internal/app
```

## Before accepting live traffic

1. Build the release and run the repository’s **Verify** workflow. It runs the race-enabled Go tests, checks for reachable dependency vulnerabilities, builds the image and checks the container on Linux.
2. On staging, use the same proxy, storage type and limits as production. Set the public HTTPS URL, independent database and signing keys, and named operator accounts. Keep secrets and encrypted backups outside the repository. Route only the webhook path through the public proxy.
3. Configure each source’s token or signature. For a provider that cannot authenticate, explicitly select **Allow unsigned webhooks** on that source if anyone with its URL may submit events. Send a test event from the provider. Confirm its delivery ID, destination, status and expected business effect. Repeat that ID and check the receiver performs the action once.
4. Send representative, synthetic traffic at the expected peak and for the longest planned downstream outage. Monitor acknowledgement latency, process memory, free disk and the oldest pending event. Confirm your provider honors retry responses and its retry window covers that outage. Size the two queue quotas and the data volume accordingly.
5. Stop the staging destination, send a signed event and restart Ackhaven. Confirm the event remains pending. Bring the destination back and verify delivery. Test the alert by keeping a pending event past the configured threshold.
6. Restore a backup into a separate volume with outbound access to live destinations blocked. Compare queue counts and event IDs before enabling any deliveries.

## Database encryption

The supplied container and example configurations require a database key. Generate a dedicated key with `openssl rand -hex 32`. Set `DATABASE_ENCRYPTION_KEY` in a private environment file, or set `DATABASE_ENCRYPTION_KEY_FILE` to a mounted secret containing that hex string. Use one method. A secret file must be readable by the container's UID 65532. Store a recoverable copy outside the data volume and its backups. Receivers only need the signing secret.

Ackhaven encrypts SQLite pages before writing them. This covers webhook bodies, headers, URLs, delivery IDs, error details and database audit records. The encrypted store uses AES-256-XTS, an encrypted rollback journal and `synchronous=EXTRA`. Readers and writers can contend during commits, so measure acknowledgement latency at your expected traffic level. The existing plaintext mode uses WAL. [SQLite synchronization modes](https://www.sqlite.org/pragma.html#pragma_synchronous)

A stolen database or cold backup requires the matching key. Encryption exposes file sizes and timing and provides confidentiality without authenticating disk changes or detecting rollback to an older copy. Someone controlling a running relay or an authorized administrator account can read deliveries. Container and proxy logs, receiver storage, manual exports and old plaintext backups need their own protection. Operational logs can contain source names, event IDs and IP addresses.

### Convert an existing plaintext queue

An older configuration without the key or `require_database_encryption` can still serve plaintext. Adding a key to the environment selects encrypted storage. Startup with a mismatched key or file format fails. Conversion is explicit so a deployment can prepare and verify a new volume before switching traffic.

1. Pause incoming traffic, stop administrative writes and record `/relay status` and `/relay pending` using the current deployment. Stop the relay and take a protected cold backup. Leave the old volume intact.
2. Build the new image, configure a newly generated database key, and keep the existing `RELAY_SECRET`. Set `require_database_encryption: true` in the mounted configuration. Keep `db_path` pointing at the old plaintext queue for the copy step.
3. For the standard Compose project, use a **new, empty** named volume. The first container invocation initializes its ownership from the image. Substitute your image tag and a unique volume name if needed.

   ```sh
   docker compose build relay
   docker volume create ackhaven-queue-encrypted
   docker run --rm -v ackhaven-queue-encrypted:/data ackhaven help
   docker compose run --rm --no-deps -v ackhaven-queue-encrypted:/encrypted relay encrypt-db --out=/encrypted/relay.sqlite
   ```

   The command requires the relay to be stopped, takes a consistent SQLite snapshot and verifies the encrypted copy with `PRAGMA integrity_check`. It refuses to overwrite an existing destination.
4. Point the Compose `relay-data` volume at the verified new volume. With the default `db_path: /data/relay.sqlite`, the volume declaration becomes

   ```yaml
   volumes:
     relay-data:
       external: true
       name: ackhaven-queue-encrypted
   ```

5. With intake still paused, run `docker compose run --rm --no-deps relay status` and `docker compose run --rm --no-deps relay pending`. Compare counts and IDs with the original. Start the server and reopen intake. The old volume, snapshots and backups still contain plaintext. Restrict access and retire them under your retention policy after verification.

## Backup, restore and rollback

For a cold backup, pause intake at the proxy so the provider can retry, then stop Ackhaven. Back up the entire mounted data volume, including any journal files and, for legacy queues, any WAL files. Save the matching config and secrets through your secret-management system. Record the image version, time and pending count. Restart Ackhaven and reopen intake. For encrypted queues, use this stopped-volume procedure. A generic SQLite client cannot open the encrypted file.

During restore, stop Ackhaven, restore into a separate volume owned by UID 65532, and point a staging instance at it with live egress blocked. Run `/relay status` and `/relay pending`, compare them with the backup record, and test against an isolated receiver. Restore the matching database encryption key to open an encrypted queue. Restore the original relay secret to decrypt stored sender credentials and sign deliveries.

Back up before upgrades. When opening an older database, Ackhaven creates missing indexes and initializes pending-byte accounting if that migration has not run. Plan disk headroom and measure startup time on a copy. To roll back, restore the pre-upgrade backup alongside the previous image and reconcile any deliveries accepted since that backup with the provider and receiver.

## When an alert fires

| Observation | Operator action |
|---|---|
| One source returns 429 | Check the source’s pending backlog, destination response time and concurrent requests. Keep the sender’s stable ID for retries. |
| Several sources return 503 | Check disk headroom, total pending usage and active requests. Restore destination throughput or expand the volume. |
| Health is green and the oldest event is growing older | Inspect the oldest pending row and its next attempt. Restore its destination and retry when safe. |
| Verification starts returning 401 or 403 | Confirm provider credentials, source verification settings and proxy forwarding. Keep the source authenticated during recovery. |
| A credential was exposed | Rotate it at both ends. Review event history, audit records, backup access and operator sessions. Changing the relay secret requires a plan for re-entering encrypted source verification secrets. |

The primary receiver should verify the v2 signature, allow only its expected source and delivery mode, validate its payload schema and implement transactional idempotency. Disable real side effects in mirrors and debug environments. A restored or replayed event can arrive again.
