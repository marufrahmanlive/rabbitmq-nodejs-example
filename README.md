# Simple Node RabbitMQ (amqplib) example — DLQ enabled

Lightweight example showing direct `amqplib` usage with a publisher and a consumer.
This project demonstrates broker-managed dead-letter handling instead of in-consumer
retry loops.

**Repository files**

- `config.js` — queue/exchange/routing and connection options (includes DLX/DLQ args)
- `connection.js` — singleton AMQP connection helper
- `publisher.js` — example publisher script that sends a message
- `consumer.js` — consumer with dead-letter (DLQ) handling
- `consumer.v2.js` — alternate consumer with retry logic using message headers
- `docker-compose.yml` — optional local RabbitMQ for testing
- `package.json` — project metadata and scripts
- `.gitignore` — local ignores for Node/RabbitMQ development

**How it works**

- `publisher.js` publishes orders to `order.exchange` with routing key `order.created`.
- `consumer.js` asserts the main queue `order.queue` using the options in `config.js`.
- `order.queue` is configured with:
  - `x-dead-letter-exchange`: `order.dlx`
  - `x-dead-letter-routing-key`: `order.failed`
- The consumer also asserts a dead-letter exchange `order.dlx` and a dead-letter queue
  `order.dlq`, then binds `order.dlq` to `order.dlx` using routing key `order.failed`.
- On processing failure the consumer calls `channel.nack(msg, false, false)`.
- RabbitMQ routes failed messages to `order.dlx`/`order.dlq` automatically.

This removes retry complexity from the consumer and uses broker-managed DLQ routing for
failed messages.

> Note: `consumer.v2.js` is available as an alternate retry-based consumer. It
> republishs failed messages with an `x-retries` header up to a configured limit
> and then discards or DLQs the message.

**Important note**

RabbitMQ does not allow redeclaring a queue with different arguments.
If `order.queue` already exists without DLX settings, delete it before running the
consumer, or change the queue name in `config.js`.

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
or DLQ routing on failure:

- `ACK sent ✓` for successful messages
- `NACK sent — message routed to DLQ (order.dlq)` for failures

Tip: `consumer.js` currently simulates a failure for certain sample orders, so you
can test DLQ routing quickly.

**Configuration**

- `config.js` contains all queue/exchange names and options.
- `consumer.js` asserts the DLX and DLQ topology in addition to the main queue.
- `publisher.js` sends messages unchanged to the normal exchange/routing key.

**Dead-letter handling**

- Main queue: `order.queue`
- Dead-letter exchange: `order.dlx`
- Dead-letter queue: `order.dlq`
- DLQ routing key: `order.failed`

To handle failed messages, add a separate consumer for `order.dlq` and implement
inspection, persistence, alerting, or retry workflows.

If you'd like, I can also add a sample `dlq-consumer.js` that reads from `order.dlq`
and logs failed payloads.
