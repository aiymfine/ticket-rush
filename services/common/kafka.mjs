// Shared Kafka helpers: producer with idempotence enabled (broker-side
// dedup of producer retries) and a consumer runner with a dead-letter
// queue for poison messages.
import { Kafka } from 'kafkajs';
import { isRetryableDbError, sleep } from './db.mjs';

export function createKafka(serviceName) {
  const brokers = (process.env.KAFKA_BROKERS || 'kafka:9092').split(',');
  return new Kafka({
    clientId: `ticket-rush-${serviceName}`,
    brokers,
    retry: { retries: 10, initialRetryInterval: 300, maxRetryInterval: 3_000 },
    connectionTimeout: 10_000,
  });
}

export async function connectProducer(kafka) {
  const producer = kafka.producer({ idempotent: true, acks: -1 });
  await producer.connect();
  return producer;
}

// Creates a consumer bound to a DLQ topic:
//  - handler throws err.poison → raw bytes are dead-lettered, offset
//    commits, the pipeline keeps flowing;
//  - any other handler error → logged and skipped (every handler is
//    idempotent, so redelivery after a crash is always safe).
export async function runConsumer({ kafka, producer, serviceName, groupId, topics, dlqTopic, handler, log = console }) {
  const consumer = kafka.consumer({
    groupId,
    sessionTimeout: 30_000,
    rebalanceTimeout: 60_000,
  });
  await consumer.connect();
  for (const topic of topics) {
    await consumer.subscribe({ topic });
  }
  await consumer.run({
    autoCommitInterval: 1_000,
    eachMessage: async ({ topic, partition, message }) => {
      try {
        await handler({ topic, partition, message });
      } catch (err) {
        if (err && err.poison) {
          log.warn(`[kafka] poison on ${topic}[${partition}] offset ${message.offset} → ${dlqTopic}: ${err.message}`);
          await producer.send({
            topic: dlqTopic,
            messages: [{
              key: message.key,
              value: message.value,
              headers: {
                originalTopic: topic,
                originalPartition: String(partition),
                originalOffset: message.offset,
                error: String(err.message).slice(0, 300),
                deadLetteredAt: new Date().toISOString(),
                source: serviceName,
              },
            }],
          });
          return;
        }
        if (isRetryableDbError(err)) {
          // Transient infrastructure failure (DB node down etc.). Retry
          // the message in place with backoff (handlers are idempotent on
          // redelivery); if the DB stays unavailable, exit so Docker
          // restarts the service — the consumer resumes from the last
          // committed offset (at-least-once).
          const backoffs = [1000, 3000, 5000, 10000, 15000];
          for (const waitMs of backoffs) {
            await sleep(waitMs);
            try {
              await handler({ topic, partition, message });
              return;
            } catch (again) {
              err = again;
              if (!isRetryableDbError(again)) break;
            }
          }
          if (isRetryableDbError(err)) {
            log.error(`[kafka] persistent DB error on ${topic}[${partition}] offset ${message.offset} after retries: ${err.message} — exiting; Docker will restart the service`);
            process.exit(1);
          }
        }
        // Business/processing error: record and skip. State stays consistent
        // because every handler is idempotent on redelivery.
        log.error(`[kafka] handler error on ${topic}[${partition}] offset ${message.offset}: ${err.message}`);
      }
    },
  });
  return consumer;
}
