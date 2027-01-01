import { v4 as uuidv4 } from 'uuid';
import { DomainEvent, buildEvent, OrderItem } from '../shared/types';
import { inventoryPool } from '../db';
import { Topics, ensureTopics } from '../config/topics';
import { OutboxRelay } from '../shared/outbox';
import { kafka } from '../config/kafka';

async function handleInventoryEvent(event: DomainEvent): Promise<void> {
  let client;
  try {
    client = await inventoryPool.connect();
    await client.query('BEGIN');

    const { rows: seen } = await client.query(
      'SELECT 1 FROM processed_events WHERE event_id = $1',
      [event.eventId],
    );
    if (seen.length > 0) { await client.query('ROLLBACK'); return; }

    const { sagaId, orderId, type, payload } = event;

    if (type === 'RESERVE_INVENTORY') {
      const items = payload.items as OrderItem[];
      console.log(`[InventoryService] Checking stock for ${items.length} item(s)...`);

      const unavailable: string[] = [];
      for (const item of items) {
        const { rows } = await client.query(
          `SELECT stock, reserved FROM inventory WHERE product_id = $1`,
          [item.productId],
        );
        const inv = rows[0];
        if (!inv || inv.stock - inv.reserved < item.quantity) {
          unavailable.push(item.productId);
        }
      }

      if (unavailable.length === 0) {
        const reservationId = uuidv4();
        for (const item of items) {
          await client.query(
            `UPDATE inventory SET reserved = reserved + $1 WHERE product_id = $2`,
            [item.quantity, item.productId],
          );
        }
        await client.query(
          `INSERT INTO reservations (id, order_id, items) VALUES ($1, $2, $3)`,
          [reservationId, orderId, JSON.stringify(items)],
        );
        const reply = buildEvent('INVENTORY_RESERVED', sagaId, orderId, { reservationId });
        await client.query(
          `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
          [reply.eventId, Topics.INVENTORY_EVENTS, JSON.stringify(reply)],
        );
        console.log(`[InventoryService] Reserved → ${reservationId.slice(0, 8)}`);

      } else {
        const reason = `Insufficient stock for: ${unavailable.join(', ')}`;
        const reply = buildEvent('INVENTORY_RESERVATION_FAILED', sagaId, orderId, { reason });
        await client.query(
          `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
          [reply.eventId, Topics.INVENTORY_EVENTS, JSON.stringify(reply)],
        );
        console.log(`[InventoryService] Insufficient stock: ${unavailable.join(', ')}`);
      }

    } else if (type === 'RELEASE_INVENTORY') {
      const reservationId = payload.reservationId as string;

      const { rows } = await client.query(
        `SELECT items FROM reservations WHERE id = $1 AND status = 'ACTIVE'`,
        [reservationId],
      );
      if (!rows[0]) { await client.query('ROLLBACK'); return; }

      for (const item of rows[0].items as OrderItem[]) {
        await client.query(
          `UPDATE inventory SET reserved = reserved - $1 WHERE product_id = $2`,
          [item.quantity, item.productId],
        );
      }
      await client.query(
        `UPDATE reservations SET status = 'RELEASED' WHERE id = $1`,
        [reservationId],
      );
      const reply = buildEvent('INVENTORY_RELEASED', sagaId, orderId, { reservationId });
      await client.query(
        `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
        [reply.eventId, Topics.INVENTORY_EVENTS, JSON.stringify(reply)],
      );
      console.log(`[InventoryService] Released reservation ${reservationId.slice(0, 8)}`);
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
  await inventoryPool.query('SELECT 1');
  console.log('[inventory-service] inventory_db connected ✓');

  await ensureTopics();
  const producer = kafka.producer();
  await producer.connect();
  console.log('[inventory-service] Kafka connected ✓');

  const relay = new OutboxRelay(inventoryPool, producer, 'inventory-service');
  relay.start(300);

  const consumer = kafka.consumer({ groupId: 'inventory-service' });
  await consumer.connect();
  await consumer.subscribe({ topics: [Topics.INVENTORY_COMMANDS], fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value!.toString());
      await handleInventoryEvent(event).catch(err => console.error('[inventory-service]', err));
    },
  });

  console.log('[inventory-service] running ✓');

  const shutdown = async () => {
    relay.stop();
    await consumer.disconnect();
    await producer.disconnect();
    await inventoryPool.end();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch(err => { console.error('[inventory-service] Fatal:', err); process.exit(1); });
