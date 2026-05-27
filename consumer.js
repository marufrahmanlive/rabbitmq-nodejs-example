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

// Maximum number of times to retry a failed message before discarding
const MAX_RETRIES = 3;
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
      throw new Error("Simulated processing error"); // Uncomment to test error handling
      const content = JSON.parse(msg.content.toString());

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

      // Use a header on the message to track retry attempts. When a message
      // fails, republish it with an incremented `x-retries` header up to
      // `MAX_RETRIES`. After that, discard (nack with requeue=false).
      const headers = (msg.properties && msg.properties.headers) || {};
      const retries = Number(headers["x-retries"] || 0);

      if (retries < MAX_RETRIES) {
        const newHeaders = Object.assign({}, headers, {
          "x-retries": retries + 1
        });

        // Republish the same payload back to the exchange with updated headers.
        // Use the original routing key so it lands back on the same queue.
        channel.publish(
          EXCHANGE_NAME,
          msg.fields.routingKey || ROUTING_KEY,
          msg.content,
          {
            persistent: true,
            headers: newHeaders
          }
        );

        // ACK the original message so it is removed from the queue.
        channel.ack(msg);
        console.error(
          `[Consumer]   Requeued — retry ${retries + 1}/${MAX_RETRIES}`
        );
      } else {
        // Exceeded retries: discard the message (send to DLX if configured),
        // by nack'ing with requeue=false. Alternatively you could `ack` and
        // publish to a dedicated dead-letter queue.
        channel.nack(msg, false, false);
        console.error(
          `[Consumer]   Discarded — exceeded ${MAX_RETRIES} retries`
        );
      }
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
