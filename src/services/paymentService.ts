import { v4 as uuidv4 } from 'uuid';
import { DomainEvent, buildEvent } from '../shared/types';
import { paymentPool } from '../db';
import { Topics, ensureTopics } from '../config/topics';
import { OutboxRelay } from '../shared/outbox';
import { kafka } from '../config/kafka';

async function handlePaymentEvent(event: DomainEvent): Promise<void> {
  let client;
  try {
    client = await paymentPool.connect();
    await client.query('BEGIN');

    const { rows: seen } = await client.query(
      'SELECT 1 FROM processed_events WHERE event_id = $1',
      [event.eventId],
    );
    if (seen.length > 0) { await client.query('ROLLBACK'); return; }

    const { sagaId, orderId, payload } = event;
    const amount      = payload.amount as number;
    const failPayment = payload.failPayment as boolean;

    console.log(`[PaymentService] Processing £${amount} for order ${orderId.slice(0, 8)}...`);

    if (failPayment) {
      const reply = buildEvent('PAYMENT_FAILED', sagaId, orderId, { reason: 'Card declined' });
      await client.query(
        `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
        [reply.eventId, Topics.PAYMENT_EVENTS, JSON.stringify(reply)],
      );
      console.log(`[PaymentService] ❌ Card declined for order ${orderId.slice(0, 8)}`);
    } else {
      const paymentId = uuidv4();
      await client.query(
        `INSERT INTO payments (id, order_id, amount, status) VALUES ($1, $2, $3, 'PROCESSED')`,
        [paymentId, orderId, amount],
      );
      const reply = buildEvent('PAYMENT_PROCESSED', sagaId, orderId, { paymentId });
      await client.query(
        `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
        [reply.eventId, Topics.PAYMENT_EVENTS, JSON.stringify(reply)],
      );
      console.log(`[PaymentService] ✅ Payment ${paymentId.slice(0, 8)} processed`);
    }

    await client.query('INSERT INTO processed_events (event_id) VALUES ($1)', [event.eventId]);
    await client.query('COMMIT');
  } catch (err) {
    if (client) await client.query('ROLLBACK');
    throw err;
  } finally {
    if (client) client.release();
  }
}

async function main(): Promise<void> {
  await paymentPool.query('SELECT 1');
  console.log('[payment-service] payment_db connected ✓');

  await ensureTopics();
  const producer = kafka.producer();
  await producer.connect();
  console.log('[payment-service] Kafka connected ✓');

  const relay = new OutboxRelay(paymentPool, producer, 'payment-service');
  relay.start(300);

  const consumer = kafka.consumer({ groupId: 'payment-service' });
  await consumer.connect();
  await consumer.subscribe({ topics: [Topics.PAYMENT_COMMANDS], fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value!.toString());
      await handlePaymentEvent(event).catch(err => console.error('[payment-service]', err));
    },
  });

  console.log('[payment-service] running ✓');

  const shutdown = async () => {
    relay.stop();
    await consumer.disconnect();
    await producer.disconnect();
    await paymentPool.end();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch(err => { console.error('[payment-service] Fatal:', err); process.exit(1); });
