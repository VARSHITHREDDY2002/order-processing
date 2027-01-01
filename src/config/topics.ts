import { kafka } from './kafka';

// Topic naming convention:
//   <service>.commands  → orchestrator → service  (what to do)
//   <service>.events    → service → orchestrator  (what happened)
//   order.created       → order-service → orchestrator (domain event via outbox)
//   order.events        → orchestrator → order-service (confirm/fail)
export const Topics = {
  ORDER_CREATED:        'order.created',
  INVENTORY_COMMANDS:   'inventory.commands',
  INVENTORY_EVENTS:     'inventory.events',
  PAYMENT_COMMANDS:     'payment.commands',
  PAYMENT_EVENTS:       'payment.events',
  ORDER_EVENTS:         'order.events',
} as const;

export type TopicName = (typeof Topics)[keyof typeof Topics];

export async function ensureTopics(): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({
      waitForLeaders: true,
      topics: Object.values(Topics).map(topic => ({
        topic,
        numPartitions: 1,
        replicationFactor: 1,
      })),
    });
    console.log('[Kafka] Topics ready ✓');
  } finally {
    await admin.disconnect();
  }
}
