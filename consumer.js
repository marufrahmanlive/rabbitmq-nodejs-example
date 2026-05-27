const { getConnection } = require("./connection");
const {
  QUEUE_NAME,
  EXCHANGE_NAME,
  EXCHANGE_TYPE,
  ROUTING_KEY,
  QUEUE_OPTIONS,
  EXCHANGE_OPTIONS,
  PREFETCH_COUNT
} = require("./config");

// Dead-letter topology names
const DLX_NAME = "order.dlx";
const DLQ_NAME = "order.dlq";
const DLX_ROUTING_KEY = "order.failed";
/**
 * Sets up topology (same assertions as publisher — safe to call multiple times,
 * AMQP assertions are idempotent) then starts consuming.
 *
 * Order:
 *   1. assertQueue
 *   2. assertExchange
 *   3. bindQueue
 *   4. consume
 */
async function startConsumer() {
  const conn = await getConnection();
  const channel = await conn.createChannel();

  // ── Step 1: Assert Queue ────────────────────────────────────────────────
  console.log(`\n[Consumer] Step 1 — assertQueue: "${QUEUE_NAME}"`);
  const queueInfo = await channel.assertQueue(QUEUE_NAME, QUEUE_OPTIONS);
  console.log(
    `[Consumer]   Queue ready | messages waiting: ${queueInfo.messageCount}`
  );

  // ── Step 2: Assert Exchange ─────────────────────────────────────────────
  console.log(
    `[Consumer] Step 2 — assertExchange: "${EXCHANGE_NAME}" (${EXCHANGE_TYPE})`
  );
  await channel.assertExchange(EXCHANGE_NAME, EXCHANGE_TYPE, EXCHANGE_OPTIONS);
  console.log(`[Consumer]   Exchange ready`);

  // ── Step 3: Bind Queue ──────────────────────────────────────────────────
  console.log(
    `[Consumer] Step 3 — bindQueue: "${QUEUE_NAME}" → "${EXCHANGE_NAME}" via key "${ROUTING_KEY}"`
  );
  await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY);
  console.log(`[Consumer]   Binding ready`);

  // ── Setup Dead-Letter Exchange / Queue ────────────────────────────────
  console.log(
    `[Consumer] Step 3.1 — ensure DLX: "${DLX_NAME}" and DLQ: "${DLQ_NAME}"`
  );
  await channel.assertExchange(DLX_NAME, "direct", EXCHANGE_OPTIONS);
  await channel.assertQueue(DLQ_NAME, { durable: true });
  await channel.bindQueue(DLQ_NAME, DLX_NAME, DLX_ROUTING_KEY);
  console.log(`[Consumer]   DLX/DLQ ready`);

  // Limit unacknowledged messages per consumer (fair dispatch)
  await channel.prefetch(PREFETCH_COUNT);

  // ── Step 4: Consume ─────────────────────────────────────────────────────
  console.log(
    `[Consumer] Step 4 — consume from "${QUEUE_NAME}" (waiting for messages...)\n`
  );

  await channel.consume(QUEUE_NAME, async msg => {
    if (!msg) {
      // null msg means the consumer was cancelled by the broker
      console.warn("[Consumer] Consumer cancelled by broker");
      return;
    }

    try {
      const content = JSON.parse(msg.content.toString());

      if (["ORD-002", "ORD-003"].includes(content?.orderId)) {
        throw new Error("Simulated processing error"); // Uncomment to test error handling
      }

      console.log("─".repeat(50));
      console.log(`[Consumer] ✓ Message received`);
      console.log(`[Consumer]   routingKey : ${msg.fields.routingKey}`);
      console.log(`[Consumer]   exchange   : ${msg.fields.exchange}`);
      console.log(`[Consumer]   deliveryTag: ${msg.fields.deliveryTag}`);
      console.log(`[Consumer]   payload    :`, content);

      // ── Your business logic here ───────────────────────────────────────
      await processOrder(content);
      // ──────────────────────────────────────────────────────────────────

      // Acknowledge: tell broker the message was processed successfully
      channel.ack(msg);
      console.log(`[Consumer]   ACK sent ✓`);
    } catch (err) {
      console.error(`[Consumer] ✗ Processing failed:`, err.message);

      // NACK without requeue — message will be routed to the queue's DLX/DLQ
      // as configured in `QUEUE_OPTIONS` (x-dead-letter-exchange / routing key).
      channel.nack(msg, false, false);
      console.error(
        `[Consumer]   NACK sent — message routed to DLQ (${DLQ_NAME})`
      );
    }
  });
}

/**
 * Simulated business logic for processing an order.
 * Replace with your real handler (DB writes, notifications, etc.)
 */
async function processOrder(order) {
  // Simulate async work (e.g. DB write, external API call)
  await new Promise(resolve => setTimeout(resolve, 100));
  console.log(
    `[Consumer]   Processed order ${order.orderId} for product "${order.product}"`
  );
}

// ── Run standalone ────────────────────────────────────────────────────────────
startConsumer().catch(err => {
  console.error("[Consumer] Fatal error:", err.message);
  process.exit(1);
});
