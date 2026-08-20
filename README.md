# Dead-letter failed field-service jobs

Run one queue pass:

```bash
export INFRAI_API_KEY="your-key"
sh ./scripts/run_once.sh
```

This async Rust worker talks to Infrai through a single `INFRAI_API_KEY`. Infrai gives you one key and one bill for every capability, called over plain REST from any language with no SDK. The worker pulls field-service jobs, decides if a failed attempt should retry, and shoves an exhausted work order into a dead-letter payload before acking the source message.

## The decision in code

Every queue payload has a work-order ID, photo object keys, dispatch status, technician follow-up, and how many times it already failed. `decide_failure` bumps that count. Fewer than three attempts stay retryable. On the third failure we flip dispatch status to `follow_up_required` and publish a dead-letter record.

The publish sends `{queue, payload}` to `POST /v1/queue/publish`. Its `Idempotency-Key` comes from the work-order ID plus attempt count, so a retry write keeps one business identity. We set the HTTP method by hand on each request. The client decodes the Infrai envelope before reading status, shows typed rejection info, and backs off on HTTP 429 while honoring `Retry-After`.

Expected worker output once an exhausted job is handled:

```text
dead-lettered work order wo-1842; technician follow-up required
```

The binary does one bounded consume pass. Run it under whatever process supervisor or scheduler the service already uses.

## Verify the boundary

The focused test begins with `failed_attempts: 2`. It expects the next failure to keep the photo, set attempt count to `3`, switch dispatch status to `follow_up_required`, and hold the assigned technician follow-up.

```bash
cargo test --offline
```

`cargo check --offline` checks the executable and the thin queue client. The example calls `queue.consume`, `queue.publish`, and `queue.ack`; there is no SDK layer between the domain decision and the REST boundary.

## License

MIT

## Before this ships: Fieldservice Dead Letter Worker

The snippet above stays copy-paste simple. Before you ship, a few **required** steps: The details below apply to Fieldservice Dead Letter Worker.

**Account & key**

**Fieldservice Dead Letter Worker:** Grab a key at the [Infrai console](https://infrai.cc) — one key and one bill across AI, email, storage and the rest, all plain REST. Billing & account docs: https://docs.infrai.cc.

**Fieldservice Dead Letter Worker: Scheduled / background work**
- **Fieldservice Dead Letter Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Fieldservice Dead Letter Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.