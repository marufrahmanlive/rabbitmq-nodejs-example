const { getConnection } = require("./connection");
const {
  QUEUE_NAME,
  EXCHANGE_NAME,
  EXCHANGE_TYPE,
  ROUTING_KEY,
  QUEUE_OPTIONS,
  EXCHANGE_OPTIONS,
  PUBLISH_OPTIONS
} = require("./config");

/**
 * Sets up the topology and publishes a message.
 *
 * Order (as required):
 *   1. assertQueue    – declare the queue
 *   2. assertExchange – declare the exchange
 *   3. bindQueue      – bind queue to exchange with routing key
 *   4. publish        – send the message
 */
async function publishMessage(payload) {
  const conn = await getConnection();
  const channel = await conn.createChannel();

  try {
    // ── Step 1: Assert Queue ──────────────────────────────────────────────
    console.log(`\n[Publisher] Step 1 — assertQueue: "${QUEUE_NAME}"`);
    const queueInfo = await channel.assertQueue(QUEUE_NAME, QUEUE_OPTIONS);
    console.log(
      `[Publisher]   Queue ready | messages in queue: ${queueInfo.messageCount} | consumers: ${queueInfo.consumerCount}`
    );

    // ── Step 2: Assert Exchange ───────────────────────────────────────────
    console.log(
      `[Publisher] Step 2 — assertExchange: "${EXCHANGE_NAME}" (${EXCHANGE_TYPE})`
    );
    await channel.assertExchange(
      EXCHANGE_NAME,
      EXCHANGE_TYPE,
      EXCHANGE_OPTIONS
    );
    console.log(`[Publisher]   Exchange ready`);

    // ── Step 3: Bind Queue to Exchange ────────────────────────────────────
    console.log(
      `[Publisher] Step 3 — bindQueue: "${QUEUE_NAME}" → "${EXCHANGE_NAME}" via key "${ROUTING_KEY}"`
    );
    await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY);
    console.log(`[Publisher]   Binding ready`);

    // ── Step 4: Publish Message ───────────────────────────────────────────
    const messageBuffer = Buffer.from(JSON.stringify(payload));

    console.log(
      `[Publisher] Step 4 — publish message to exchange "${EXCHANGE_NAME}"`
    );
    const published = channel.publish(
      EXCHANGE_NAME,
      ROUTING_KEY,
      messageBuffer,
      PUBLISH_OPTIONS
    );

    if (published) {
      console.log(`[Publisher]   ✓ Message published:`, payload);
    } else {
      console.warn(
        `[Publisher]   ✗ Publish returned false — channel write buffer full`
      );
    }
  } finally {
    // Always close the channel after publishing
    await channel.close();
  }
}

// ── Run standalone ────────────────────────────────────────────────────────────
(async () => {
  const orders = [
    {
      orderId: "ORD-001",
      product: "Laptop",
      qty: 1,
      price: 1299.99,
      timestamp: new Date()
    },
    {
      orderId: "ORD-002",
      product: "Monitor",
      qty: 2,
      price: 399.99,
      timestamp: new Date()
    },
    {
      orderId: "ORD-003",
      product: "Keyboard",
      qty: 3,
      price: 79.99,
      timestamp: new Date()
    }
  ];

  for (const order of orders) {
    await publishMessage(order);
  }

  console.log("\n[Publisher] All messages published. Exiting.\n");
  process.exit(0);
})();
