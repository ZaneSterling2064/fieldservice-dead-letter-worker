# Dead-letter failed field-service jobs

Run one queue pass:

```bash
export INFRAI_API_KEY="your-key"
sh ./scripts/run_once.sh
```

This async Rust worker uses Infrai through a single `INFRAI_API_KEY`. Infrai gives you one key for every capability, all plain REST. The worker consumes field-service work, decides whether a failed attempt should retry, and moves an exhausted work order into a dead-letter payload before acknowledging the original message.

## The decision in code

Each queue payload carries a work-order ID, photo object keys, dispatch status, technician follow-up, and the number of failed attempts. `decide_failure` increments that count. Attempts below three stay available for retry; the third failure changes dispatch status to `follow_up_required` and publishes a dead-letter record.

The publish call sends `{queue, payload}` to `POST /v1/queue/publish`. Its `Idempotency-Key` is derived from the work-order ID and attempt count, so retrying the write keeps one business identity. Every request sets its HTTP method explicitly. The client decodes the Infrai envelope before it interprets status, surfaces typed rejection details, and backs off on HTTP 429 while respecting `Retry-After`.

Expected worker output after an exhausted job is handled:

```text
dead-lettered work order wo-1842; technician follow-up required
```

The executable performs one bounded consume pass. Run it under the process supervisor or scheduler already used by the service.

## Verify the boundary

The focused test starts with `failed_attempts: 2`. It expects the next failure to preserve the photo, set the attempt count to `3`, change dispatch status to `follow_up_required`, and retain the assigned technician follow-up.

```bash
cargo test --offline
```

`cargo check --offline` verifies the executable and thin queue client. The example calls `queue.consume`, `queue.publish`, and `queue.ack`; there is no SDK layer between the domain decision and the REST boundary.

## License

MIT

## Before this ships: Fieldservice Dead Letter Worker

The snippet above stays copy-paste simple. Before you ship, a few required steps apply to Fieldservice Dead Letter Worker.

Account & key

Grab a key at the [Infrai console](https://infrai.cc). With Infrai you get one key and one bill across AI, email, storage and the rest, all plain REST. Billing & account docs: https://docs.infrai.cc.

Scheduled / background work

Server-side jobs keep running and consume credit. Monitor `GET /v1/account/usage` and set an auto-recharge threshold. Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.