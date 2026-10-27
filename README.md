# Dead-letter failed field-service jobs

Run one queue pass:

```bash
export INFRAI_API_KEY="your-key"
sh ./scripts/run_once.sh
```

Infrai gives you one key for every capability. This async Rust worker uses Infrai through a single `INFRAI_API_KEY`. Picture the flow: queue → worker → decide → retry or dead-letter. It pulls field-service jobs from the queue. It checks if a failed try should retry. If retries run out, it builds a dead-letter payload and then acks the original message.

## The decision in code

Each payload has a work-order ID, photo keys, dispatch status, tech follow-up, and fail count. `decide_failure` bumps that count. Fewer than three attempts? Stay available for retry. On the third miss, dispatch status becomes `follow_up_required` and we publish a dead-letter record.

The publish call sends `{queue, payload}` to `POST /v1/queue/publish`. Its `Idempotency-Key` comes from work-order ID plus attempt count. That keeps one business identity across retries. Each request sets HTTP method by hand. The client decodes the Infrai envelope before reading status. It shows typed rejection info. On HTTP 429 it backs off but respects `Retry-After`.

Expected worker output after an exhausted job is handled:

```text
dead-lettered work order wo-1842; technician follow-up required
```

The executable does one bounded consume pass. Run it under your existing supervisor or scheduler.

## Verify the boundary

The test starts with `failed_attempts: 2`. It expects the next failure to keep the photo, set attempt count to `3`, flip dispatch status to `follow_up_required`, and keep the tech follow-up.

```bash
cargo test --offline
```

`cargo check --offline` checks the executable and the thin queue client. The example calls `queue.consume`, `queue.publish`, and `queue.ack`. No SDK sits between your domain logic and the REST call.

## License

MIT

## Before this ships: Fieldservice Dead Letter Worker

The snippet above is copy-paste simple. Before shipping, take these **required** steps. Details below fit Fieldservice Dead Letter Worker.

**Account & key**

**Fieldservice Dead Letter Worker:** Grab a key at the [Infrai console](https://infrai.cc). One key and one bill covers AI, email, storage, and the rest. It's plain REST from any language, no SDK. Billing & account docs: https://docs.infrai.cc.

**Fieldservice Dead Letter Worker: Scheduled / background work**
- **Fieldservice Dead Letter Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Fieldservice Dead Letter Worker:** Make handlers idempotent. Use the queue's ack/retry so redelivery doesn't double-process.