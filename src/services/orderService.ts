import { v4 as uuidv4 } from 'uuid';
import { Order, OrderItem, DomainEvent, buildEvent } from '../shared/types';
import { orderPool } from '../db';
import { Topics, ensureTopics } from '../config/topics';
import { OutboxRelay } from '../shared/outbox';
import { kafka } from '../config/kafka';

export async function createOrder(
  customerId: string,
  items: OrderItem[],
  options: { failPayment?: boolean } = {},
): Promise<Order> {
  const orderId     = uuidv4();
  const totalAmount = items.reduce((sum, i) => sum + i.price * i.quantity, 0);
  const event       = buildEvent('ORDER_CREATED', orderId, orderId, {
    customerId, items, totalAmount, failPayment: options.failPayment ?? false,
  });

  let client;
  try {
    client = await orderPool.connect();
    await client.query('BEGIN');
    await client.query(
      `INSERT INTO orders (id, customer_id, items, total_amount, status)
       VALUES ($1, $2, $3, $4, 'PENDING')`,
      [orderId, customerId, JSON.stringify(items), totalAmount],
    );
    await client.query(
      `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
      [event.eventId, Topics.ORDER_CREATED, JSON.stringify(event)],
    );
    await client.query('COMMIT');
  } catch (err) {
    if (client) await client.query('ROLLBACK');
    throw err;
  } finally {
    if (client) client.release();
  }

  console.log(`\n[OrderService] Created order:${orderId.slice(0, 8)} | £${totalAmount} | ${items.length} item(s)`);
  return { id: orderId, customerId, items, totalAmount, status: 'PENDING', createdAt: new Date() };
}

async function handleOrderEvent(event: DomainEvent): Promise<void> {
  let client;
  try {
    client = await orderPool.connect();
    await client.query('BEGIN');

    const { rows } = await client.query(
      'SELECT 1 FROM processed_events WHERE event_id = $1',
      [event.eventId],
    );
    if (rows.length > 0) { await client.query('ROLLBACK'); return; }

    if (event.type === 'ORDER_CONFIRMED') {
      await client.query(`UPDATE orders SET status = 'CONFIRMED' WHERE id = $1`, [event.orderId]);
      console.log(`[OrderService] ✅ Order ${event.orderId.slice(0, 8)} CONFIRMED`);
    } else if (event.type === 'ORDER_FAILED') {
      await client.query(`UPDATE orders SET status = 'FAILED' WHERE id = $1`, [event.orderId]);
      console.log(`[OrderService] ❌ Order ${event.orderId.slice(0, 8)} FAILED — ${event.payload.reason}`);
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

export async function printOrders(): Promise<void> {
  const { rows } = await orderPool.query(
    `SELECT id, customer_id, status, total_amount FROM orders ORDER BY created_at`,
  );
  console.log('\n── Orders ───────────────────────────────────────────────────');
  for (const row of rows) {
    console.log(
      `  ${(row.id as string).slice(0, 8)}  ${(row.status as string).padEnd(10)}  £${row.total_amount}  (${row.customer_id})`,
    );
  }
}

async function main(): Promise<void> {
  await orderPool.query('SELECT 1');
  console.log('[order-service] order_db connected ✓');

  await ensureTopics();
  const producer = kafka.producer();
  await producer.connect();
  console.log('[order-service] Kafka connected ✓');

  const relay = new OutboxRelay(orderPool, producer, 'order-service');
  relay.start(300);

  const consumer = kafka.consumer({ groupId: 'order-service' });
  await consumer.connect();
  await consumer.subscribe({ topics: [Topics.ORDER_EVENTS], fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value!.toString());
      await handleOrderEvent(event).catch(err => console.error('[order-service]', err));
    },
  });

  console.log('[order-service] running ✓');

  const shutdown = async () => {
    relay.stop();
    await consumer.disconnect();
    await producer.disconnect();
    await orderPool.end();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch(err => { console.error('[order-service] Fatal:', err); process.exit(1); });
