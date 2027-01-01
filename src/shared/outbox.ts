import { Pool } from 'pg';
import { Producer } from 'kafkajs';

interface OutboxRow {
  id: string;
  topic: string;
  event: Record<string, unknown>;
}

// ─────────────────────────────────────────────────────────────────────────────
// OutboxRelay — polls the outbox table in a service's own DB and publishes
// pending entries to Kafka.  One relay per service; all share one producer.
//
// Relay query uses FOR UPDATE SKIP LOCKED so multiple relay instances (or a
// restart race) never double-publish the same row.
//
// deliver_after column: entries inserted with a future timestamp are ignored
// until that time arrives — this is how DB-native retry delay works.
// No setTimeout, no in-memory state.  If the process crashes, the scheduled
// entry survives in Postgres and fires when the relay restarts.
//
// At-least-once guarantee:
//   producer.send() first → UPDATE status = 'PUBLISHED' second.
//   If the process dies between the two, the row stays PENDING and is
//   re-published on restart.  Consumer-side IdempotentTransaction deduplicates.
// ─────────────────────────────────────────────────────────────────────────────
export class OutboxRelay {
  private timer: NodeJS.Timeout | null = null;
  private running = false;

  constructor(
    private pool: Pool,
    private producer: Producer,
    private name: string,
  ) {}

  start(pollMs = 300): void {
    this.timer = setInterval(() => void this.relay(), pollMs);
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
  }

  private async relay(): Promise<void> {
    if (this.running) return;
    this.running = true;
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');

      const { rows } = await client.query<OutboxRow>(`
        SELECT id, topic, event FROM outbox
        WHERE  status = 'PENDING'
          AND  deliver_after <= NOW()
        ORDER  BY created_at
        LIMIT  10
        FOR UPDATE SKIP LOCKED
      `);

      for (const row of rows) {
        await this.producer.send({
          topic: row.topic,
          messages: [{
            key:   (row.event.orderId as string) ?? null,
            value: JSON.stringify(row.event),
          }],
        });
        await client.query(
          `UPDATE outbox SET status = 'PUBLISHED', published_at = NOW() WHERE id = $1`,
          [row.id],
        );
        console.log(
          `  [${this.name}:Relay] ${(row.event.type as string).padEnd(38)} ► ${row.topic}`,
        );
      }

      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      const code = (err as NodeJS.ErrnoException).code;
      if (code !== 'ECONNREFUSED' && code !== '57P01') {
        console.error(`[${this.name}:Relay] Error:`, (err as Error).message);
      }
    } finally {
      client.release();
      this.running = false;
    }
  }
}
