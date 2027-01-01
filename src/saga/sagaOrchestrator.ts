import { DomainEvent, buildEvent, SagaState } from '../shared/types';
import { sagaPool } from '../db';
import { Topics, ensureTopics } from '../config/topics';
import { OutboxRelay } from '../shared/outbox';
import { kafka } from '../config/kafka';
import { getNextState, isTerminal } from './sagaStateMachine';

function log(sagaId: string, from: string, to: string): void {
  console.log(`[SagaOrchestrator] [${sagaId.slice(0, 8)}] ${from.padEnd(26)} → ${to}`);
}

async function handleSagaEvent(event: DomainEvent): Promise<void> {
  let client;
  try {
    client = await sagaPool.connect();
    await client.query('BEGIN');

    const { rows: seen } = await client.query(
      'SELECT 1 FROM processed_events WHERE event_id = $1',
      [event.eventId],
    );
    if (seen.length > 0) { await client.query('ROLLBACK'); return; }

    const { sagaId, orderId, type, payload } = event;

    switch (type) {

      case 'ORDER_CREATED': {
        const items       = payload.items as unknown[];
        const totalAmount = payload.totalAmount as number;
        const failPayment = (payload.failPayment as boolean) ?? false;
        await client.query(
          `INSERT INTO sagas (id, order_id, state, items, total_amount, fail_payment)
           VALUES ($1, $2, 'AWAITING_INVENTORY', $3, $4, $5)`,
          [sagaId, orderId, JSON.stringify(items), totalAmount, failPayment],
        );
        const cmd = buildEvent('RESERVE_INVENTORY', sagaId, orderId, { items });
        await client.query(
          `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
          [cmd.eventId, Topics.INVENTORY_COMMANDS, JSON.stringify(cmd)],
        );
        log(sagaId, 'STARTED', 'AWAITING_INVENTORY');
        break;
      }

      case 'INVENTORY_RESERVED': {
        const { rows } = await client.query('SELECT * FROM sagas WHERE id = $1', [sagaId]);
        if (!rows[0]) break;
        const reservationId = payload.reservationId as string;
        const next = getNextState(rows[0].state as SagaState, 'INVENTORY_RESERVED');
        if (!next) break;
        await client.query(
          `UPDATE sagas SET state = $1, reservation_id = $2, updated_at = NOW() WHERE id = $3`,
          [next, reservationId, sagaId],
        );
        const cmd = buildEvent('PROCESS_PAYMENT', sagaId, orderId, {
          amount:      parseFloat(rows[0].total_amount as string),
          failPayment: rows[0].fail_payment as boolean,
        });
        await client.query(
          `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
          [cmd.eventId, Topics.PAYMENT_COMMANDS, JSON.stringify(cmd)],
        );
        log(sagaId, rows[0].state as string, next);
        break;
      }

      case 'INVENTORY_RESERVATION_FAILED': {
        const { rows } = await client.query('SELECT * FROM sagas WHERE id = $1', [sagaId]);
        if (!rows[0]) break;
        const reason = payload.reason as string;
        const next = getNextState(rows[0].state as SagaState, 'INVENTORY_RESERVATION_FAILED');
        if (!next) break;
        await client.query(
          `UPDATE sagas SET state = $1, updated_at = NOW() WHERE id = $2`, [next, sagaId],
        );
        const cmd = buildEvent('ORDER_FAILED', sagaId, orderId, { orderId, reason });
        await client.query(
          `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
          [cmd.eventId, Topics.ORDER_EVENTS, JSON.stringify(cmd)],
        );
        log(sagaId, rows[0].state as string, next);
        break;
      }

      case 'PAYMENT_PROCESSED': {
        const { rows } = await client.query('SELECT * FROM sagas WHERE id = $1', [sagaId]);
        if (!rows[0]) break;
        const paymentId = payload.paymentId as string;
        const next = getNextState(rows[0].state as SagaState, 'PAYMENT_PROCESSED');
        if (!next) break;
        await client.query(
          `UPDATE sagas SET state = $1, payment_id = $2, updated_at = NOW() WHERE id = $3`,
          [next, paymentId, sagaId],
        );
        const cmd = buildEvent('ORDER_CONFIRMED', sagaId, orderId, { orderId });
        await client.query(
          `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
          [cmd.eventId, Topics.ORDER_EVENTS, JSON.stringify(cmd)],
        );
        log(sagaId, rows[0].state as string, next);
        break;
      }

      case 'PAYMENT_FAILED': {
        const { rows } = await client.query('SELECT * FROM sagas WHERE id = $1', [sagaId]);
        if (!rows[0]) break;
        const saga  = rows[0];
        const state = saga.state as SagaState;
        if (isTerminal(state) || state === 'COMPENSATING_INVENTORY') break;

        const retryCount = parseInt(saga.retry_count as string, 10);
        const maxRetries = parseInt(saga.max_retries as string, 10);

        if (retryCount < maxRetries) {
          const attempt      = retryCount + 1;
          const delayMs      = attempt * 500;
          const deliverAfter = new Date(Date.now() + delayMs);
          await client.query(
            `UPDATE sagas SET retry_count = $1, updated_at = NOW() WHERE id = $2`,
            [attempt, sagaId],
          );
          const cmd = buildEvent('PROCESS_PAYMENT', sagaId, orderId, {
            amount:      parseFloat(saga.total_amount as string),
            failPayment: saga.fail_payment as boolean,
          });
          await client.query(
            `INSERT INTO outbox (id, topic, event, deliver_after) VALUES ($1, $2, $3, $4)`,
            [cmd.eventId, Topics.PAYMENT_COMMANDS, JSON.stringify(cmd), deliverAfter],
          );
          console.log(`[SagaOrchestrator] [${sagaId.slice(0, 8)}] Retry ${attempt}/${maxRetries} in ${delayMs}ms`);
        } else {
          const next = getNextState(state, 'PAYMENT_FAILED')!;
          await client.query(
            `UPDATE sagas SET state = $1, updated_at = NOW() WHERE id = $2`, [next, sagaId],
          );
          const cmd = buildEvent('RELEASE_INVENTORY', sagaId, orderId, {
            reservationId: saga.reservation_id as string,
          });
          await client.query(
            `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
            [cmd.eventId, Topics.INVENTORY_COMMANDS, JSON.stringify(cmd)],
          );
          log(sagaId, state, next);
          console.log(`[SagaOrchestrator] [${sagaId.slice(0, 8)}] Max retries — compensating`);
        }
        break;
      }

      case 'INVENTORY_RELEASED': {
        const { rows } = await client.query('SELECT * FROM sagas WHERE id = $1', [sagaId]);
        if (!rows[0]) break;
        const next = getNextState(rows[0].state as SagaState, 'INVENTORY_RELEASED');
        if (!next) break;
        await client.query(
          `UPDATE sagas SET state = $1, updated_at = NOW() WHERE id = $2`, [next, sagaId],
        );
        const cmd = buildEvent('ORDER_FAILED', sagaId, orderId, {
          orderId,
          reason: 'Payment failed — inventory reservation reversed',
        });
        await client.query(
          `INSERT INTO outbox (id, topic, event) VALUES ($1, $2, $3)`,
          [cmd.eventId, Topics.ORDER_EVENTS, JSON.stringify(cmd)],
        );
        log(sagaId, rows[0].state as string, next);
        break;
      }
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

export async function printSagaSummary(): Promise<void> {
  const { rows } = await sagaPool.query(
    `SELECT id, state, total_amount, retry_count FROM sagas ORDER BY created_at`,
  );
  console.log('\n── Sagas ────────────────────────────────────────────────────');
  for (const row of rows) {
    const retries = (row.retry_count as number) > 0 ? `  retried:${row.retry_count}` : '';
    console.log(
      `  ${(row.id as string).slice(0, 8)}  ${(row.state as string).padEnd(26)}  £${row.total_amount}${retries}`,
    );
  }
  console.log('─────────────────────────────────────────────────────────────');
}

async function main(): Promise<void> {
  await sagaPool.query('SELECT 1');
  console.log('[saga-service] saga_db connected ✓');

  await ensureTopics();
  const producer = kafka.producer();
  await producer.connect();
  console.log('[saga-service] Kafka connected ✓');

  const relay = new OutboxRelay(sagaPool, producer, 'saga-orchestrator');
  relay.start(300);

  const consumer = kafka.consumer({ groupId: 'saga-orchestrator' });
  await consumer.connect();
  await consumer.subscribe({
    topics: [Topics.ORDER_CREATED, Topics.INVENTORY_EVENTS, Topics.PAYMENT_EVENTS],
    fromBeginning: false,
  });
  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value!.toString());
      await handleSagaEvent(event).catch(err => console.error('[saga-service]', err));
    },
  });

  console.log('[saga-service] running ✓');

  const shutdown = async () => {
    relay.stop();
    await consumer.disconnect();
    await producer.disconnect();
    await sagaPool.end();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch(err => { console.error('[saga-service] Fatal:', err); process.exit(1); });
