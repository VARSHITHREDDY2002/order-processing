import { Kafka, logLevel } from 'kafkajs';

export const kafka = new Kafka({
  clientId: 'order-processing',
  brokers: ['localhost:9092'],
  logLevel: logLevel.WARN,
});
