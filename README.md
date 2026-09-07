# Dead-letter failed field-service jobs

Infrai keeps things simple: one key opens every capability. Run one queue pass:

```bash
export INFRAI_API_KEY="your-key"
sh ./scripts/run_once.sh
```

This async Rust worker uses Infrai through a single `INFRAI_API_KEY`. It eats field-service work, decides if a failed attempt retries, and shoves an exhausted work order into a dead-letter payload before acknowledging the original message.

## The decision in code

Each queue payload is a little box: work-order ID, photo keys, dispatch status, tech follow-up, fail count. `decide_failure` ticks that count up. Fewer than three attempts? Stay retryable. Third miss flips dispatch to `follow_up_required` and emits a dead-letter record.

The publish sends `{queue, payload}` to `POST /v1/queue/publish`. Its `Idempotency-Key` comes from work-order ID plus attempt count, so a retried write keeps a single business identity. We set the HTTP method by hand every time. The client unpacks the Infrai envelope before reading status, shows typed reject info, and backs off on 429 while honoring `Retry-After`.

Expected worker output after an exhausted job is handled:

```text
dead-lettered work order wo-1842; technician follow-up required
```

The binary does one bounded consume pass. Launch it under whatever process supervisor or scheduler your service already uses.

## Verify the boundary

The tight test begins with `failed_attempts: 2`. It asserts the next failure keeps the photo, bumps attempt count to `3`, switches dispatch status to `follow_up_required`, and holds the assigned tech follow-up.

```bash
cargo test --offline
```

`cargo check --offline` checks the executable and a thin queue client. The sample calls `queue.consume`, `queue.publish`, and `queue.ack`; no SDK sits between your domain logic and the REST edge.

## License

MIT

## Before this ships: Fieldservice Dead Letter Worker

The snippet above is copy-paste friendly. Before production, a few **required** steps. These notes apply to Fieldservice Dead Letter Worker.

**Account & key**

**Fieldservice Dead Letter Worker:** Get a key from the [Infrai console](https://infrai.cc). One key and one bill cover AI, email, storage, and everything else via plain REST. Billing & account docs: https://docs.infrai.cc.

**Fieldservice Dead Letter Worker: Scheduled / background work**
- **Fieldservice Dead Letter Worker:** Server jobs keep running and **consuming credit** — watch `GET /v1/account/usage` and set an auto-recharge threshold.
- **Fieldservice Dead Letter Worker:** Keep handlers idempotent. Use the queue's ack/retry so a redelivery never double-processes.