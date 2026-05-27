const amqp = require('amqplib');
const { RABBITMQ_URL } = require('./config');

let connection = null;

/**
 * Returns a singleton AMQP connection.
 * Re-uses an existing connection if already established.
 */
async function getConnection() {
  if (!connection) {
    console.log(`[RabbitMQ] Connecting to ${RABBITMQ_URL} ...`);
    connection = await amqp.connect(RABBITMQ_URL);

    // Graceful teardown on process exit
    process.once('SIGINT',  () => closeConnection());
    process.once('SIGTERM', () => closeConnection());

    connection.on('error', (err) => {
      console.error('[RabbitMQ] Connection error:', err.message);
      connection = null;
    });

    connection.on('close', () => {
      console.warn('[RabbitMQ] Connection closed');
      connection = null;
    });

    console.log('[RabbitMQ] Connected ✓');
  }

  return connection;
}

async function closeConnection() {
  if (connection) {
    await connection.close();
    connection = null;
    console.log('[RabbitMQ] Connection closed gracefully');
  }
}

module.exports = { getConnection, closeConnection };
