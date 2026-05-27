// RabbitMQ Configuration
module.exports = {
  RABBITMQ_URL: process.env.RABBITMQ_URL || "amqp://guest:guest@localhost:5672",

  QUEUE_NAME: "order.queue",
  EXCHANGE_NAME: "order.exchange",
  EXCHANGE_TYPE: "direct", // 'direct' | 'topic' | 'fanout' | 'headers'
  ROUTING_KEY: "order.created",

  // Queue options
  QUEUE_OPTIONS: {
    durable: true, // Queue survives broker restart
    arguments: {
      "x-dead-letter-exchange": "order.dlx",
      "x-dead-letter-routing-key": "order.failed"
    }
  },

  // Exchange options
  EXCHANGE_OPTIONS: {
    durable: true // Exchange survives broker restart
  },

  // Message publish options
  PUBLISH_OPTIONS: {
    persistent: true, // Message survives broker restart
    contentType: "application/json"
  },

  // Consumer prefetch (how many unacked msgs a consumer holds at once)
  PREFETCH_COUNT: 1
};
