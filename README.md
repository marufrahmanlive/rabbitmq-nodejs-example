# Simple Node RabbitMQ (amqplib) example

Lightweight example showing direct `amqplib` usage with a publisher and a consumer.
The consumer asserts topology (queue, exchange, binding) and consumes messages; the
publisher sends example messages to the exchange.

**Repository files**

- `config.js` — queue/exchange/routing and connection options
- `connection.js` — singleton AMQP connection helper
- `publisher.js` — example publisher script that sends a message
- `consumer.js` — consumer with retry logic and message handler
- `docker-compose.yml` — optional local RabbitMQ for testing
- `package.json` — project metadata and scripts

**How it works**

- The consumer asserts the queue and exchange, binds the queue, and starts consuming.
- On processing failure the consumer tracks retries using an `x-retries` message header.
  - If retries < 3 the consumer republishes the message with `x-retries` incremented
    and `ack`s the original message so it is removed from the queue.
  - If retries >= 3 the consumer discards the message by `nack`ing with `requeue=false`.
- This strategy prevents infinite requeue loops and enables optional dead-lettering
  when a DLX is configured on the queue.

**Run locally**

1. Start RabbitMQ (uses the included `docker-compose.yml`):

```bash
docker-compose up -d
```

2. Install dependencies:

```bash
npm install
```

3. Start the consumer (in one terminal):

```bash
node consumer.js
```

4. Send a test message (in another terminal):

```bash
node publisher.js
```

You should see consumer logs indicating receipt and either successful processing,
requeue attempts ("Requeued — retry X/3"), or final discard ("Discarded — exceeded 3 retries").

Tip: `consumer.js` contains a simulated error throw you can enable to test retries.

**Configuration**

- All queue/exchange names and options are defined in `config.js`.
- Messages are published with `persistent: true` so they survive broker restarts when
  queues/exchanges are durable (see `config.js` options).

**Notes & next steps**

- If you prefer explicit dead-letter handling, add a DLX and a dedicated dead-letter
  queue in `config.js` and update the consumer to publish expired messages there
  instead of discarding.
- The current retry approach embeds the retry count in message headers so the count
  travels with the message regardless of how it's routed.

If you'd like, I can:

- run a quick local demo showing the retry logs, or
- update `consumer.js` to forward expired messages to a dedicated dead-letter queue.
