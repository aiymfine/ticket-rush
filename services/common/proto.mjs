// Loads the protobuf schemas once and exports message types plus a
// poison-message-aware decoder.
import protobuf from 'protobufjs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const SCHEMA_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', '..', 'schemas');

const root = new protobuf.Root();
await root.load(
  [
    path.join(SCHEMA_DIR, 'orders_events.proto'),
    path.join(SCHEMA_DIR, 'payments_events.proto'),
  ],
  { keepCase: true }
);

export const OrderPlaced = root.lookupType('tickr.OrderPlaced');
export const PaymentResult = root.lookupType('tickr.PaymentResult');
export const ReservationExpired = root.lookupType('tickr.ReservationExpired');

export class PoisonMessageError extends Error {
  constructor(reason) {
    super(`poison message: ${reason}`);
    this.poison = true;
  }
}

// Decodes a Kafka message value. Garbage input throws or fails verify and
// is reported as a poison message (→ DLQ) instead of crashing the consumer.
export function decodeOrThrow(Type, buffer) {
  let message;
  try {
    message = Type.decode(buffer);
  } catch (err) {
    throw new PoisonMessageError(`decode failed: ${err.message}`);
  }
  const problem = Type.verify(message);
  if (problem) throw new PoisonMessageError(`verify failed: ${problem}`);
  if (!message.order_id) throw new PoisonMessageError('missing order_id');
  return message;
}
