# Relay

> This project is archived and no longer maintained; it was a standalone project built on sample data.
> The technical write-ups now live in my profile repository ([relay-redis-lease-queue.md](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-redis-lease-queue.md), [relay-queue-races.md](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-queue-races.md) and [relay-lease-fencing.md](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-lease-fencing.md)), and the amoCRM recipes moved to [aioamocrm/examples](https://github.com/sinnercode228/aioamocrm/tree/main/examples).

[![CI](https://github.com/sinnercode228/integration-hub/actions/workflows/ci.yml/badge.svg)](https://github.com/sinnercode228/integration-hub/actions/workflows/ci.yml)

Relay receives webhooks and fans them out to destinations. A source can be Tilda, amoCRM, Bitrix24 or any system that signs its JSON with an `X-Relay-Signature` header (HMAC-SHA256); destinations are Telegram, Google Sheets, amoCRM, email over SMTP and outgoing webhooks. Each delivery runs as a separate job with its own retries, and anything that never gets through waits in dead letters, with its attempt history, until someone replays it. The backend is FastAPI and httpx, events are stored in SQLite, the queue lives in Redis or in process memory, and routes and field mapping are in one YAML file. The dashboard is React 19 and TypeScript.

This README is written as a runbook: most of it is about what Relay does when something on either side fails. Configuration and deployment come after that.

Relay is a demo project, not something built for a client. The name is made up, and every person, order and company in the fixtures and in the demo is invented. Tilda, amoCRM, Bitrix24, Telegram, Google Sheets and MoySklad are third-party services that Relay calls through their public APIs; none of them is connected to this repository.

Demo: https://sinnercode228.github.io/integration-hub/. It is the dashboard only; there is no backend on Pages. Events and failures there come from a TypeScript simulation of the pipeline that runs in the browser ([`engine.ts`](dashboard/src/api/mock/engine.ts)). Press "+ Tilda: form" on the "Send a test webhook" panel: the new event appears at the top of the list, and clicking it opens its deliveries to Telegram, Sheets and amoCRM. The dashboard re-reads the open event every 2 s, so new attempts show up on their own. The simulation fails about 30% of the deliveries created by that button, so two or three presses usually show a failure and a retry, as in the screenshot below. How the simulation differs from the backend is listed under [The demo on GitHub Pages](#the-demo-on-github-pages).

![Event details in the demo: Telegram delivered, Sheets (ConnectTimeout) and amoCRM (504) retried after 2 s, then after 4 s](docs/screenshots/event-details.png)

## The path of one webhook

```mermaid
flowchart TD
    SRC["Tilda, amoCRM, Bitrix24, signed JSON"] -->|"POST /webhooks/{source_id}"| ING["ingest: verify, normalize, idempotency key"]
    ING -->|"event and deliveries in one transaction"| DB[("SQLite")]
    ING -->|"one job per delivery"| Q["queue: Redis sorted sets or memory"]
    Q -->|"reserve with a 120 s lease"| W["worker"]
    W -->|"read event, save attempt"| DB
    W -->|"render template, send"| OUT["Telegram, Google Sheets, amoCRM, SMTP, webhook"]
    W -->|"retryable error: enqueue with backoff"| Q
    W -->|"attempts used up or permanent error"| DL["dead letters"]
    DL -->|"replay from the dashboard"| Q
```

Write-up on how the queue leases, retries and dead-letters jobs: [Relay's delivery queue on two Redis sorted sets with a 120-second lease](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-redis-lease-queue.md).

1. `POST /webhooks/<source>` reads the body, up to `RELAY_MAX_BODY_BYTES` (1 000 000 by default) ([`api/webhooks.py`](backend/src/relay/api/webhooks.py)). The source's connector checks the secret or signature and parses the body into one or more normalized events: `type`, `external_id`, `contact`, `fields`, `raw` ([`ingest.py`](backend/src/relay/ingest.py)).
2. Each event claims an idempotency key. If the key is already taken, the event is a duplicate: the id of the first event is returned and nothing else happens.
3. Routes from [`config/relay.yaml`](config/relay.yaml) are matched. One delivery record is created per matching destination, and the event with its deliveries is written to SQLite in one transaction.
4. One job per delivery goes into the queue, and the handler answers `202`. Nothing has been sent yet. Answering at once matters: the comment in [`connectors/inbound/amocrm.py`](backend/src/relay/connectors/inbound/amocrm.py) notes that amoCRM disables a webhook after repeated slow or failed responses.
5. The worker ([`worker.py`](backend/src/relay/worker.py)) leases due jobs, renders the template for each destination, calls the connector, records the attempt, and then acks the job, schedules a retry or moves it to dead letters.

What the sender sees: `202` accepted; `200` when every event in the body was a duplicate, or for Tilda's `test=test` check (answered with plain `ok`); `401` wrong secret or signature; `404` unknown source id; `413` body over the limit; `422` body that cannot be parsed. An unexpected error during intake, such as Redis being unreachable, is a `500`.

How sources authenticate. Tilda, amoCRM and Bitrix24 send a static secret, compared with `hmac.compare_digest`. Tilda sends its API key as a form field (Relay also accepts it as a query parameter or an `X-Api-Key` header), and the key is removed from the data before the event is stored. amoCRM gets a token in the webhook URL. Bitrix24 sends `auth[application_token]`, and the token is dropped from the stored payload. Only the generic source is signed: `X-Relay-Signature: t=<unix>,v1=<hex>` over `<t>.<body>`, with a 300 s window and several `v1=` values allowed for secret rotation ([`security.py`](backend/src/relay/security.py)). `relay sign --secret <s> --file body.json` prints that header.

## When things fail

The first sections follow one lead on the `site-leads` route in [`config/relay.yaml`](config/relay.yaml), which sends every form from the site to a Telegram chat, a row in Google Sheets and a lead in amoCRM. The lead arrives while Telegram answers `429` and amoCRM is timing out. Those are three deliveries and three jobs, so a failure in one does not hold up the other two.

### Telegram answers 429

The Telegram connector reads `parameters.retry_after` from the error body and raises a retryable error that carries it ([`connectors/outbound/telegram.py`](backend/src/relay/connectors/outbound/telegram.py)). The worker schedules the next attempt at the larger of its own backoff and that hint, capped at `RELAY_BACKOFF_MAX_SECONDS` (3600). In [`test_pipeline.py`](backend/tests/test_pipeline.py), `retry_after: 40` gives a delay of 40 s instead of the base 2 s. In the dashboard the delivery shows as `retrying`, with `next_attempt_at` set and the `429` in its attempt history.

Things to know:

- Every 429 uses one of the delivery's attempts (8 by default), so a long run of 429s ends in dead letters.
- The worker has no per-destination rate limit. With `RELAY_WORKER_CONCURRENCY=4`, up to four messages can go to the same chat at the same time.
- Telegram does not follow the general HTTP rule below: only `429` and `5xx` are retried. `400` (chat not found) and `403` (bot blocked) dead-letter on the first attempt.
- Text longer than 4096 characters is cut and ends with `…`. In HTML mode only the visible text counts, as in Telegram: tags are free, an entity such as `&amp;` is one character, the cut never splits a tag or entity, and tags still open at the cut are closed. Limit long fields with `truncate` in the template if the end of the message matters.

### A destination is slow or down

In the scenario, the amoCRM request times out. httpx waits up to `RELAY_HTTP_TIMEOUT_SECONDS` (10 s) for each phase of the request, and `asyncio.wait_for` cuts the whole attempt off at twice that, 20 s, unless the destination sets `timeout_seconds`. A timeout is transient, so the delivery is retried after about 2 s, then 4, 8 and so on.

The delay comes from `RetryPolicy` in [`worker.py`](backend/src/relay/worker.py): `min(3600, 2·2^(n−1))` seconds, multiplied by `1 − 0.2·random()`, so jitter only shortens a pause and never pushes it past the cap. If the destination sent `Retry-After` (seconds or an HTTP date), the delay is `max(delay, min(retry_after, 3600))`. With the default 8 attempts the pauses are about 2, 4, 8, 16, 32, 64 and 128 s, about four minutes in total. `amocrm-leads` sets `max_attempts: 12` in the config, which stretches that to about an hour.

[`connectors/http.py`](backend/src/relay/connectors/http.py) is the one place that decides what is retryable for HTTP destinations: `408`, `409`, `425`, `429`, any `5xx`, timeouts and transport errors. When the attempts run out, the delivery becomes `dead`. Once none of the event's deliveries is still pending, the event becomes `partial` if some of them got through, or `failed` if none did.

An amoCRM lead takes two requests: the lead with its contact, then a note with the form comment ([`connectors/outbound/amocrm.py`](backend/src/relay/connectors/outbound/amocrm.py)). Once the lead exists, nothing that happens to the note fails the delivery, because a retry would create the lead a second time. An HTTP error, a network error or a timeout on the note goes into `note_error` in the delivery's result ("Destination response" in the dashboard), and the delivery is `delivered` with the lead id. The note gets up to 5 s (`note_timeout_seconds` in the destination's options) and gives up half a second before the attempt's timeout at the latest, so the worker never cuts the attempt off in the middle of the note and loses the lead id. If the lead request left less than that half second, the note is not sent and `note_error` says so.

### A destination rejects the request, or the template is broken

Every other `4xx` is permanent and dead-letters on the first attempt, with the start of the response body (300 characters) as `last_error`. Connectors refine the rule where an API needs it:

| Destination | Retried | Straight to dead letters |
|---|---|---|
| Telegram | 429 (delay from `parameters.retry_after`), 5xx | every other 4xx: 400 chat not found, 403 bot blocked |
| Google Sheets | 401: with a service account the cached token is dropped and the next attempt gets a new one; with a static `access_token` the retries reuse the same token | general rule |
| amoCRM | general rule | 401 (the token is static, there is no OAuth refresh) |
| SMTP | reply codes below 500, connection errors | reply codes 500 and above, all recipients refused |

For a service account, Relay gets the Google token itself, without the Google SDK (an RS256 JWT signed with PyJWT), and keeps it cached until 60 s before it expires ([`google_sheets.py`](backend/src/relay/connectors/outbound/google_sheets.py)).

Error text is stored only after `redact` has cut the connector's secrets out of it; Telegram has the bot token in the URL. The 429 test above also checks that a Sheets token inside a `ConnectError` message does not reach `last_error`.

Templates are rendered in the worker, on every attempt. An unknown filter or a filter argument that is not a literal gives `template error: ...`, and an empty required field gives, for example, `telegram: rendered 'text' is empty` (`name` is the required field for an amoCRM lead). Both are permanent, so a typo in `relay.yaml` shows up as a dead letter, not as endless retries. Fix the YAML, restart, replay. If the route or destination that a stored delivery points at has been removed from the config, the delivery dead-letters with `... is not configured anymore`.

### The amoCRM token has expired

Creating leads: amoCRM answers `401`, and the connector treats that as final ([`connectors/outbound/amocrm.py`](backend/src/relay/connectors/outbound/amocrm.py)). Retrying with the same token cannot help, so every lead delivery dead-letters at once instead of spending an hour in backoff. The code has no OAuth refresh; `AMOCRM_ACCESS_TOKEN` is a long-lived token that you rotate yourself. The procedure: put the new token in the environment, restart (the config and the connectors are built once at startup), open the dashboard, replay the dead letters. A replay renders the lead again from the event stored at intake, so nothing is lost while the event is in the store.

Receiving webhooks from amoCRM: account webhooks are not signed, so the URL carries a token, `/webhooks/amocrm?token=...`, compared in constant time. If the token changes on the Relay side and the URL in amoCRM is not updated, every call gets `401` and a `webhook.signature_rejected` warning in the log. Because amoCRM switches off a webhook that keeps failing (step 4 above), fix this quickly and then check in the amoCRM settings that the webhook is still enabled.

### The same webhook arrives twice

CRMs and site builders resend webhooks on timeouts, so duplicates are normal traffic. [`derive_key`](backend/src/relay/idempotency.py) takes the first key available:

1. the `Idempotency-Key` header, if the sender set one;
2. the id the source system reports: `entity:id:action:last_modified` for amoCRM, `event:id:ts` for Bitrix24, `tranid` for Tilda (the order's `orderid` if there is no `tranid`), the configured `id_field` for the generic source;
3. a SHA-256 of the request body.

Because of `last_modified`, the next edit of the same amoCRM deal gets a new key and goes through as a new event. amoCRM can pack several entities into one request; each becomes a separate event, and keys from the header or the body then get `:index` appended.

With Redis the key is claimed with `SET NX EX` for seven days (`RELAY_IDEMPOTENCY_TTL_SECONDS`), and its value is the new event's id. Without Redis it is a dict in process memory with the same TTL, and it is empty after a restart. If writing the event to the store fails, the key is released, otherwise the sender's retry would also count as a duplicate. If the event is stored but none of its jobs can be queued, its deliveries are marked `dead` with `not queued at intake (<error type>)`, so the event shows as `failed` in the dashboard, and then the key is released: the sender gets `500`, and its retry comes in as a new event. If some of its jobs did get into the queue before the failure, a worker may already be sending them, so the key is kept and the deliveries stay `pending`: the sender still gets `500`, the retry is answered as a duplicate, the jobs that got in are delivered as usual, and the sweep (see [Relay restarts](#relay-restarts-or-redis-is-unavailable)) queues the rest. The same happens if the key cannot be released: the deliveries go back to `pending` and the sweep sends the stored event. Both cases are logged as `webhook.enqueue_failed` with `queued` and `released`. If the key expires between `SET` and `GET`, the claim is retried. A repeat with a taken key gets `200 {"accepted": [], "duplicates": ["evt_..."]}` and a `webhook.duplicate` log line; the deliveries of the first event are not touched.

The same idea is applied outbound: the webhook connector sends `Idempotency-Key: <delivery id>`, the same on every attempt, and `X-Relay-Attempt`, so a receiver can drop a retry it has already processed.

### A worker dies in the middle of a delivery

Jobs are leased, not popped. [`queue/redis.py`](backend/src/relay/queue/redis.py) keeps three keys:

```
relay:q:scheduled   ZSET  job -> earliest time it can be picked up
relay:q:inflight    ZSET  job -> lease deadline
relay:q:dead        HASH  delivery_id -> {job, reason, at}
```

I built the queue on sorted sets because a delayed retry is then a `ZADD` with a future score, and no separate delay queue is needed. Enqueuing the same job again only moves its time.

The worker claims due jobs with one Lua script that reads them with `ZRANGEBYSCORE` and moves each from `scheduled` to `inflight` with a 120 s lease (`RELAY_LEASE_SECONDS`), in a single atomic step ([`queue/redis.py`](backend/src/relay/queue/redis.py)). Every worker loop starts with `requeue_expired`, a second script that moves jobs with an expired lease from `inflight` back to `scheduled` with `ZADD NX`. Earlier versions read the members in one round trip and moved them in a `MULTI` in the next, so with several workers on one Redis a retry could run before its backoff and one delivery could go out twice in parallel. [`tests/test_queue_races.py`](backend/tests/test_queue_races.py) puts a second worker into exactly that gap and runs on fakeredis and, in CI, on a real Redis 7; [the write-up on how I found and closed them](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-queue-races.md) has the details.

The `inflight` score is the lease deadline, and it doubles as a fencing token. `reserve` returns it with the job. The worker renews the lease with `extend` before it sends, every third of the lease while the connector runs (40 s by default), and again before it writes the result, each time with the newest token, and finishes with `retry`, `bury` or `ack`; each of these is one script that acts only while the member's score still equals the worker's token. A worker whose lease ran out and was taken over gets `None` or `False` back, logs `worker.lease_lost` and writes nothing: not the delivery record, not the queue. If that happens during the request, it also cancels the request. A renewal is never cancelled midway: when the request ends during one, the worker waits for the renewal to return, so it never misses a token that Redis has already written. If Redis cannot be reached for a renewal, ownership is unknown rather than lost, so the worker logs `worker.lease_unknown` and carries on: during the request it keeps waiting and tries again on the next tick, and before the write it saves anyway; a re-run then finds the attempt instead of sending again ([write-up](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-lease-fencing.md)). A renewal that failed may still have reached Redis, for example when only the reply was lost. The Redis queue keeps the deadline that renewal tried to set, and the next renewal of the same token accepts it as well, so the worker does not take its own renewal for a takeover and cancel its request. The in-process queue ([`queue/memory.py`](backend/src/relay/queue/memory.py)) follows the same rules with dicts.

What that means when something crashes:

- An exception outside the connector call, such as the store being unreachable, is logged as `worker.job_crashed`, and the job stays in `inflight` until the lease runs out, then runs again. A connector that raises something other than `DeliveryError` is logged as `worker.connector_crashed` and recorded as a retryable attempt.
- If the process is killed, the Redis queue still has the job, and it runs again once the lease expires (at-least-once). With the memory queue the job is gone with the process; see the next section.
- The order of the steps matters. [`worker.py`](backend/src/relay/worker.py) renews its lease, saves the attempt, and then finishes the job in one atomic step: `retry` moves it from `inflight` to `scheduled`, `bury` moves it to dead letters, `ack` removes it. A kill before that step leaves the job in `inflight` with the attempt already saved, and it runs again when the lease expires; a kill can no longer leave the job in both `scheduled` and `inflight`, or in neither.
- The cost of at-least-once: if the crash comes after the connector sent the request but before the attempt was saved, the retry sends again. See [Not handled yet](#not-handled-yet).

### Relay restarts, or Redis is unavailable

With `RELAY_QUEUE_BACKEND=redis` the queue and the idempotency keys live in Redis and survive a restart of the API or the worker. Under Docker Compose, Redis runs with `--appendonly yes`, so they also survive a Redis restart. While Redis is unreachable, `/readyz` answers `503` with `"status": "degraded"`, webhooks get `500` (claiming the idempotency key is the first Redis call), and the worker logs `worker.iteration_failed` on every poll, twice a second by default. A webhook that got a `500` was either not stored, or stored and marked `failed` with its key released, so the sender's retry after Redis is back is accepted as new. There are two exceptions: Redis going away after some of the event's jobs were queued, or staying away for the release of the key. Then its deliveries stay `pending`, the retry is a duplicate, and the sweep queues the missing jobs once Redis is back.

With `RELAY_QUEUE_BACKEND=memory`, the default for `relay serve`, the queue and the idempotency keys live in the process. A restart drops every job that was waiting for its next attempt. Those deliveries stay `pending` or `retrying` in the store until the worker's sweep queues them again.

The sweep ([`worker.py`](backend/src/relay/worker.py)) runs when the worker starts, in `relay serve` and in `relay worker`, and then once per lease (`RELAY_LEASE_SECONDS`, 120 s). It reads the `pending` and `retrying` deliveries that were due more than a lease ago (`next_attempt_at`, or the last update for a delivery that has not been tried yet) and adds a job for each one that is neither scheduled nor in flight. On Redis the check and the add are one Lua script, `enqueue_missing` in [`queue/redis.py`](backend/src/relay/queue/redis.py), so the sweep cannot put back a job that a worker holds or move a retry that waits for its backoff, even with several workers sweeping at once. The lease-long grace period keeps it away from intake and replay, which write the delivery first and enqueue right after. So a delivery that lost its job is queued again at startup if it was due more than a lease ago, and otherwise one to two leases after it was due (two to four minutes by default). Each job added is logged as `delivery.requeued`. The idempotency keys are not restored, so a resend of a webhook that was accepted before the restart becomes a new event. Use Redis for anything that runs unattended.

### Replaying a dead letter

Dead letters are deliveries with status `dead`. The dashboard lists them with the event summary and the last error; the API is `GET /admin/api/dead-letters`. To send again, use `POST /admin/api/events/{event_id}/replay` for every dead delivery of an event (`?include_delivered=true` also resends the delivered ones, which is rarely what you want) or `POST /admin/api/deliveries/{delivery_id}/replay` for one delivery. The delivery goes back to `pending`, the old attempts stay in its history, `attempt_base` records how many there were so the attempt budget starts over, `replays` goes up by one, and the job goes into the queue at once. The payload is rendered from the stored event with the current template, so a template fix applies to the replay.

## Not handled yet

The code does nothing about the following. Line numbers are as of this commit.

- **A crash between claiming the key and storing the event loses the webhook.** [`ingest.py`](backend/src/relay/ingest.py#L99) claims the idempotency key at line 99 and writes the event at line 132. If the process dies in between, the Redis key points for seven days at an event that was never saved, and the sender's retries get `200` as duplicates. An exception in that gap releases the key (lines 133-135); a crash after the write leaves `pending` deliveries for the sweep.
- **An enqueue that fails after Redis applied it can still send twice.** Intake counts a job as queued only when `enqueue` returns ([`ingest.py:136-152`](backend/src/relay/ingest.py#L136-L152)). If Redis added the first job but the reply was lost, for example the connection was reset right after the write, intake marks the deliveries `dead` and releases the key (lines 165-202). A worker that reserved that job and read its delivery before the mark sends it, and the sender's retry, accepted as a new event, sends again.
- **The sweep reads at most 1000 overdue deliveries per pass** ([`worker.py:118`](backend/src/relay/worker.py#L118)), longest overdue first. If more than that are still waiting in a backlog that is a lease behind, deliveries that lost their job wait until the backlog shrinks.
- **Double sends after a crash between send and ack.** The connector call is at [`worker.py:187`](backend/src/relay/worker.py#L187), the attempt is saved at line 266 and the job is finished at lines 268-274. A kill in between means one more send after the lease expires; so does a response lost on the way back. Only the outbound webhook carries a stable idempotency header ([`connectors/outbound/webhook.py:55`](backend/src/relay/connectors/outbound/webhook.py#L55)); Telegram, SMTP, Google Sheets and amoCRM can get a second message, email, row or lead.
- **amoCRM lead creation has no token refresh.** [`connectors/outbound/amocrm.py:150-155`](backend/src/relay/connectors/outbound/amocrm.py#L150-L155) treats `401` as final; `AMOCRM_ACCESS_TOKEN` is rotated by hand, then a restart and a replay.
- **Google Sheets with a static `access_token` cannot recover from `401`.** The connector invalidates the token and retries ([`google_sheets.py:204-208`](backend/src/relay/connectors/outbound/google_sheets.py#L204-L208)), but `StaticTokenProvider.invalidate` does nothing (lines 50-51), so an expired token goes through all the attempts and dead-letters. `service_account_json` does not have this problem; the static token is for trying things out.
- **Disabling a destination drops events, it does not pause them.** [`routing.py:72-75`](backend/src/relay/routing.py#L72-L75) skips disabled destinations when deliveries are planned, so events that arrive while a destination is `enabled: false` never get a delivery for it. To pause and catch up later, stop the worker instead.
- **SQLite is the only persistent store.** The docstring of [`store/sqlite.py`](backend/src/relay/store/sqlite.py#L1-L4) says single-node and means it. `docker-compose.yml` shares one volume between the API and the worker, which works on one host (WAL and `busy_timeout`, lines 69-71) and not across hosts. The `EventStore` protocol ([`store/base.py:31`](backend/src/relay/store/base.py#L31)) is there; a Postgres implementation is not.
- **Bitrix24 enrichment runs inside the webhook request.** With `rest_webhook_url` set, [`connectors/inbound/bitrix24.py:78-79`](backend/src/relay/connectors/inbound/bitrix24.py#L78-L79) calls `crm.<entity>.get`, with a 5 s timeout (line 111), before the `202` is sent. A failure is soft (`fields.enrichment = "failed"`), but routes that need the contact's phone then get nothing, and nothing enriches the event later.
- **An attempt that outlives its lease is sent twice if its renewals fail.** [`config.py:51`](backend/src/relay/config.py#L51) accepts any positive `timeout_seconds`; the lease is 120 s by default ([`settings.py:35`](backend/src/relay/settings.py#L35)). While the request runs, the worker renews the lease every 40 s ([`worker.py:291-319`](backend/src/relay/worker.py#L291-L319)), so a slow destination alone no longer lets another worker take the job over. A renewal that fails with an error does not stop the request, though. If one worker cannot reach Redis for a whole lease while another worker can, or its event loop is blocked that long, the other worker takes the job over and sends it again. The first worker's next renewal then returns `None`, and it cancels its request, but the request may have reached the destination already. The fencing token stops the first worker from overwriting the second one's record or moving its job. Its attempt is logged (`worker.lease_lost`) and counted in `relay_delivery_attempts_total` with `outcome="lease_lost"`, but not stored in the delivery's history. `relay check-config` warns when a destination's attempt timeout is not below the lease, since only then can a renewal outage during the attempt matter.
- **Open endpoints and a token in a URL.** `/metrics`, `/healthz` and `/readyz` have no auth ([`api/ops.py`](backend/src/relay/api/ops.py)), and neither has the worker's metrics port ([`metrics.py`](backend/src/relay/metrics.py)); keep them off the public interface. The amoCRM inbound token is a query parameter ([`connectors/inbound/amocrm.py:71`](backend/src/relay/connectors/inbound/amocrm.py#L71); an `X-Relay-Token` header is accepted too). Relay's own request log records the route template, not the URL ([`api/app.py:85-86`](backend/src/relay/api/app.py#L85-L86)), but a reverse proxy in front of it logs the full URL unless told not to.

## Configuration

Everything about integrations is in one YAML file, [`config/relay.yaml`](config/relay.yaml) by default (`RELAY_CONFIG_PATH`). Process-level settings are `RELAY_*` environment variables ([`settings.py`](backend/src/relay/settings.py)). The file is read once at startup, so a change needs a restart. `relay check-config` parses it, fills in the environment and builds every connector's options without making network calls. It catches a missing variable, an unknown connector name or a route that points at a destination that does not exist; it does not catch a wrong `chat_id`.

```yaml
version: 1

sources:                      # POST /webhooks/<id>
  tilda-site:
    connector: tilda          # tilda | amocrm | bitrix24 | generic
    secret: ${TILDA_API_KEY}  # required unless allow_unsigned: true
    options: { key_field: api_key }

destinations:
  sales-telegram:
    connector: telegram       # telegram | google_sheets | amocrm_lead | smtp | webhook
    max_attempts: 12          # per-destination override, 1..50
    timeout_seconds: 10       # keep it well under RELAY_LEASE_SECONDS
    options:
      bot_token: ${TELEGRAM_BOT_TOKEN}
      chat_id: ${TELEGRAM_CHAT_ID}
  leads-sheet:
    connector: google_sheets
    options:
      spreadsheet_id: ${SHEETS_SPREADSHEET_ID}
      service_account_json: ${GOOGLE_SERVICE_ACCOUNT_JSON}

routes:
  - name: site-leads
    match:
      source: tilda-site            # string or list
      type: form.submitted          # string or list, glob allowed: "lead.*", "*"
      where:
        - { path: fields.utm.utm_source, op: in, value: [yandex, google] }
    deliver:
      - to: sales-telegram
        template:
          text: |-
            <b>New lead</b> {{ contact.name | default('no name') }}
            {{ contact.phone | phone }} · {{ fields.comment | default('') | truncate(300) }}
      - to: leads-sheet             # no template: the connector's default row
```

`where` conditions take an `op`: `eq`, `ne`, `in`, `not_in`, `contains`, `exists`, `regex`, `gt`, `lt`. `eq` also compares as strings, so `value: 142` matches a `"142"` that came from a form body. A route with an empty `match` takes everything from every source.

Secrets are written as `${VAR}` (startup fails and lists every missing variable) or `${VAR:-default}`. Every placeholder in the shipped `relay.yaml` has a default, so it starts with no environment at all. With `RELAY_ENV=prod`, Relay refuses to start while any source secret still starts with `dev-` ([`container.py`](backend/src/relay/container.py)).

Where the values come from depends on how Relay runs. Under Docker Compose, `.env` is passed into both containers (`env_file` in `docker-compose.yml`). For a local `relay serve`, `.env` is read only for the `RELAY_*` settings; the `${VAR}` placeholders in `relay.yaml` are filled from the process environment ([`config.py`](backend/src/relay/config.py)), so export them in the shell, for example with `set -a; . ./.env; set +a`. In both cases keep only the lines you have filled in, using [`.env.example`](.env.example) as the list of names. An empty `TILDA_API_KEY=` replaces the `dev-` default with an empty string and the source fails validation; a verbatim copy of `.env.example` fails `relay check-config` on all four sources.

### Mapping rules

I wrote a small template language instead of using Jinja; the parser is in [`templating.py`](backend/src/relay/templating.py). Templates are plain YAML values (strings, lists, maps) with `{{ expression }}` inside strings. An expression is a path, optionally followed by filters: `{{ fields.order.amount | float }}`, `{{ raw['Your comment'] | truncate(200, '...') }}`. Paths walk dicts and lists (`fields.items.0.sku`); a missing key gives `None`, not an error.

Paths you can use: `id`, `source`, `connector`, `type`, `external_id`, `received_at`, `contact.name`, `contact.phone`, `contact.email`, `fields.*` (connector-specific; for Tilda the form fields in lower case plus `form_id`, `form_name`, `utm` and `order`), `raw.*` (the source's fields as received, without secrets), and `event`, which is all of the above as one object. The outbound webhook's default template is `{{ event }}`.

There are 14 filters: `default(x)`, `phone` (to E.164; Russian `8...` and `9...` numbers become `+7...`), `lower`, `upper`, `strip`, `title`, `escape`, `date(fmt, tz)` (defaults `%d.%m.%Y %H:%M` and `Europe/Moscow`), `int`, `float`, `truncate(n, suffix)`, `join(sep)`, `json`, `replace(old, new)`. Filter arguments are parsed only with `ast.literal_eval`, so `{{ x | default(__import__('os')) }}` is a template error (`test_errors_and_no_code_execution` in [`test_core.py`](backend/tests/test_core.py)).

A string that is exactly one expression keeps the value's type: `amount: "{{ fields.order.amount | float }}"` becomes a number in the outgoing JSON, not a string.

Escaping is set per destination field. Telegram's `text` is sent with `parse_mode=HTML`, and the same applies to the SMTP `html` body: substituted values go through `html.escape`, while the template's own tags stay as they are. A contact named `Анна <b>` is sent as `Анна &lt;b&gt;`, so the chat shows the name as typed instead of switching to bold.

## Running it

### Locally, without Docker

Python 3.12 or newer. The queue and the idempotency keys stay in process memory, and SQLite goes to `data/relay.db`.

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -e "backend[dev]"
relay check-config        # validates config/relay.yaml; the shipped defaults need no environment
relay serve               # API + worker in one process on http://127.0.0.1:8000, OpenAPI at /docs
# in a second terminal, with .venv activated (the script calls relay sign):
examples/send.sh          # Tilda form and order, amoCRM, Bitrix24, signed partner JSON, then a duplicate
```

`send.sh` posts six requests to `http://127.0.0.1:8000` (`RELAY_URL` changes that). Five are accepted with `202` and create ten deliveries; the sixth repeats the Tilda form and gets `200` with the first event's id in `duplicates`. With the shipped defaults no destination has working credentials, which is enough to see every state in the dashboard without owning an account. The SMTP destination (`localhost:1025`) and the warehouse webhook (`localhost:9999`) point at local ports, so unless something listens there they go through the whole retry schedule and dead-letter after about four minutes. Telegram, Google Sheets and amoCRM get placeholder tokens, and the table above decides what their answers lead to: a `401` is retried for Google Sheets and final for amoCRM.

### Dashboard

```bash
cd dashboard && npm ci
npm run dev                       # http://localhost:5173, the same simulation as on Pages
VITE_API_MODE=live npm run dev    # the real API; /admin/api is proxied to 127.0.0.1:8000
```

To serve the built dashboard from the API itself, run `npm run build:admin`, then `RELAY_DASHBOARD_DIR=dashboard/dist relay serve` from the repository root, and open http://127.0.0.1:8000/admin/. In live mode the header has a field for `RELAY_ADMIN_TOKEN`; it is kept in `sessionStorage`. `?api=live` or `?api=mock` in the URL overrides the build-time mode.

### Docker Compose: API, separate worker, Redis

```bash
docker compose up --build      # http://localhost:8000/admin/
```

Without a `.env` the containers use the defaults from `relay.yaml`. For real credentials, see the note on `.env` under [Configuration](#configuration). The image builds the dashboard and serves it at `/admin/`. The `api` service runs with `RELAY_RUN_WORKER=false`, and `worker` runs `relay worker`; both use the Redis queue and share the SQLite file through the `relay-data` volume, so they have to run on one host. The image healthcheck calls `/healthz` on port 8000. The worker serves its own `/healthz` and `/metrics` on port 8001, which other containers in the Compose network can reach and which is not published to the host; its healthcheck calls that port.

### Settings an operator touches

| Variable | Default | Notes |
|---|---|---|
| `RELAY_ENV` | `dev` | `prod`: startup fails while a source secret starts with `dev-`, and the admin API answers `503` until `RELAY_ADMIN_TOKEN` is set |
| `RELAY_ADMIN_TOKEN` | unset | Bearer token for `/admin/api`. Unset outside `prod`: the admin API is open and `admin.unprotected` is logged at startup |
| `RELAY_CONFIG_PATH` | `config/relay.yaml` | |
| `RELAY_QUEUE_BACKEND` | `memory` | `redis` for anything unattended; also moves the idempotency keys to Redis |
| `RELAY_REDIS_URL` | `redis://localhost:6379/0` | |
| `RELAY_STORE_BACKEND` / `RELAY_SQLITE_PATH` | `sqlite` / `data/relay.db` | a `memory` store exists for tests |
| `RELAY_RUN_WORKER` | `true` | `false` when a separate `relay worker` runs |
| `RELAY_WORKER_CONCURRENCY` | `4` | parallel deliveries per worker process |
| `RELAY_WORKER_METRICS_PORT` | unset | `relay worker` only: serve `/metrics` and `/healthz` on this port (1 to 65535); unset, the worker serves no HTTP. Compose sets `8001` |
| `RELAY_WORKER_METRICS_HOST` | `127.0.0.1` | IPv4 address that port binds to, or a name that resolves to one; an IPv6 address such as `::` stops `relay worker` at startup. Compose sets `0.0.0.0` so that other containers can scrape it |
| `RELAY_LEASE_SECONDS` | `120` | how long a job stays in `inflight` without a renewal before another loop can take it; the worker renews it every third of that while the connector runs |
| `RELAY_MAX_ATTEMPTS` | `8` | pauses of 2, 4, 8, 16, 32, 64, 128 s, minus up to 20% jitter; about four minutes in total |
| `RELAY_BACKOFF_BASE_SECONDS` / `_FACTOR` / `_MAX_SECONDS` / `_JITTER` | `2` / `2` / `3600` / `0.2` | |
| `RELAY_HTTP_TIMEOUT_SECONDS` | `10` | outbound HTTP; an attempt is capped at twice this unless the destination sets `timeout_seconds` |
| `RELAY_IDEMPOTENCY_TTL_SECONDS` | `604800` (7 days) | how long a duplicate is recognised |
| `RELAY_MAX_BODY_BYTES` | `1000000` | `413` above this |
| `RELAY_DASHBOARD_DIR` | unset | a built dashboard to serve at `/admin/`; the Docker image sets it |
| `RELAY_STOCK_CORS_ORIGINS` | empty | comma-separated allow-list for `/api/stock` |
| `RELAY_LOG_JSON` / `RELAY_LOG_LEVEL` | `true` / `INFO` | JSON lines on stderr; `false` gives a console format |

### What to watch

`GET /healthz` is liveness and always answers. `GET /readyz` pings the store and the queue and returns `503` with `"status": "degraded"` if either fails. `GET /metrics` is Prometheus text. The series worth a panel are `relay_queue_jobs{state="ready|scheduled|in_flight|dead"}`, `relay_delivery_attempts_total{destination,connector,outcome="delivered|retry|dead"}`, `relay_delivery_duration_seconds{connector}` and `relay_events_received_total{source,result="accepted|duplicate|rejected_signature|invalid_payload|ping"}`. A first alert would be `relay_queue_jobs{state="dead"} > 0`.

Each process has its own registry and counts only what it does itself. With `relay serve` and the in-process worker, everything is on the API's `/metrics`. When `relay worker` runs separately, as in Compose, the two delivery series are counted in the worker, and the API lists them without samples. Set `RELAY_WORKER_METRICS_PORT` and the worker serves them on its own `/metrics` ([`metrics.py`](backend/src/relay/metrics.py)), together with `relay_build_info`; queue depth, received events and HTTP requests stay on the API. In Compose that is `worker:8001`, so a Prometheus container added to the same project scrapes both:

```yaml
scrape_configs:
  - job_name: relay-api
    static_configs:
      - targets: ["api:8000"]
  - job_name: relay-worker
    dns_sd_configs:          # every replica after `docker compose up --scale worker=N`
      - names: [worker]
        type: A
        port: 8001
```

Each worker replica is a target of its own, so sum over them, for example `sum by (destination, outcome) (rate(relay_delivery_attempts_total[5m]))`.

Logs are structlog JSON on stderr, one object per line ([`log.py`](backend/src/relay/log.py)). Every line written while a request is handled carries `request_id`, taken from `X-Request-ID` when a proxy sets one and generated otherwise. Values under keys named `token`, `secret`, `password`, `authorization`, `api_key` or `access_token` are replaced with `***`, and connector secrets are cut out of error messages. Lines to grep for: `webhook.accepted`, `webhook.duplicate`, `webhook.signature_rejected`, `webhook.enqueue_failed` (with `released`), `delivery.attempt` (with `outcome` and `error`), `delivery.replayed`, `delivery.requeued`, `worker.job_crashed`, `worker.iteration_failed`, `worker.sweep_failed`, `stock.serving_stale`.

## Stock levels from MoySklad

Separately from webhooks, `GET /api/stock?sku=A-1&sku=B-2` (or `?skus=A-1,B-2`, up to 50 SKUs) serves a stock widget on a storefront ([`connectors/moysklad.py`](backend/src/relay/connectors/moysklad.py), [`api/stock.py`](backend/src/relay/api/stock.py)). The MoySklad token stays on the server; the browser gets `sku`, `available` and `status` (`in_stock`, `low`, `out_of_stock`) for each item, a `stale` flag, and a CORS header for origins listed in `RELAY_STOCK_CORS_ORIGINS`. Results are cached for 60 s. Concurrent misses wait on one `asyncio.Lock` and check the cache again after it, so a burst of requests from a product page turns into one request to MoySklad's `/entity/assortment`; SKUs go into its filter in batches of 25. If MoySklad fails, values up to 900 s old are served with `stale: true` and `Cache-Control: public, max-age=0`, and `stock.serving_stale` is logged. If any requested SKU has no value that recent, the answer is `503`.

## The demo on GitHub Pages

[`.github/workflows/pages.yml`](.github/workflows/pages.yml) builds the dashboard with `VITE_API_MODE=mock` and `BASE_PATH=/<repo>/` and deploys it with `actions/deploy-pages`; the Pages source has to be set to GitHub Actions. In mock mode [`engine.ts`](dashboard/src/api/mock/engine.ts) stands in for the HTTP client. It seeds a history of events, and the "Send a test webhook" buttons run routing, the 2 to 128 s retry schedule, `Retry-After` hints, dead letters and replay in the browser, with a seeded PRNG (mulberry32) so reloads look alike. It is a simulation of the backend's rules, not the backend: the outcome of each delivery is decided up front, pauses have no jitter, a replay always succeeds, and `in_flight` is always 0.

![Dashboard overview](docs/screenshots/dashboard.png)

More screenshots: [dead letters](docs/screenshots/dead-letters.png), [connectors and routes](docs/screenshots/connectors.png), [phone, dark theme](docs/screenshots/mobile.png).

## Development

```bash
cd backend && pytest --cov=relay                 # 210 tests, 93% coverage (coverage.py, branch = true)
ruff check src tests && ruff format --check src tests && mypy   # mypy in --strict mode
cd ../dashboard && npm run lint && npm test      # ESLint + tsc, 15 Vitest tests
```

The tests need no network (respx) and no Docker (fakeredis with Lua through lupa, SQLite in a temporary directory). With `RELAY_TEST_REDIS_URL` set, the race tests and the worker's heartbeat tests use a real Redis instead. The queue and the idempotency store run the same contract tests against the in-memory and the Redis implementation, and the event store against memory and SQLite, through parametrized fixtures ([`tests/test_infra.py`](backend/tests/test_infra.py)). The worker and ingest tests use an injected clock, so backoff is tested by advancing time, not by sleeping. CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs ruff, mypy and the tests on Python 3.12, 3.13 and 3.14 with a Redis 7 service container for those tests, validates `config/relay.yaml`, runs the dashboard lint and tests, builds the dashboard and builds the Docker image.

Adding a connector is one class with `@inbound` or `@outbound` ([`connectors/base.py`](backend/src/relay/connectors/base.py)) plus an import in `connectors/inbound/__init__.py` or `connectors/outbound/__init__.py`. The pipeline, retries, metrics and the admin API's connector list pick it up from the registry.

---

Built by Грешный Котик (sinnercode). I take freelance work like this: Telegram [@sinnercode](https://t.me/sinnercode). License: [MIT](LICENSE).

> Проект в архиве и больше не поддерживается; он делался как самостоятельная работа на демонстрационных данных.
> Технические разборы теперь лежат в репозитории моего профиля ([relay-redis-lease-queue.md](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-redis-lease-queue.md), [relay-queue-races.md](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-queue-races.md) и [relay-lease-fencing.md](https://github.com/sinnercode228/sinnercode228/blob/main/notes/relay-lease-fencing.md)), а рецепты для amoCRM переехали в [aioamocrm/examples](https://github.com/sinnercode228/aioamocrm/tree/main/examples).

Relay принимает вебхуки (Tilda, amoCRM, Bitrix24, любой JSON с HMAC-подписью), сохраняет события в SQLite и доставляет их воркером в Telegram, Google Sheets, amoCRM, на почту и во внешние вебхуки. Временные ошибки повторяются с экспоненциальной задержкой, постоянные сразу уходят в dead letters, откуда их можно отправить заново из дашборда. Это демо-проект, а не работа для клиента: все люди и заказы в данных придуманы. Запуск: `pip install -e "backend[dev]" && relay serve` или `docker compose up --build`; что код пока не обрабатывает, перечислено в разделе «Not handled yet».
