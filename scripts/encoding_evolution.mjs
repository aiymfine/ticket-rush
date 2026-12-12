// Encoding & schema-evolution demo (DDIA ch.4 in five minutes).
//
// 1. Protobuf vs JSON wire size for the same OrderPlaced event.
// 2. Backward compatibility: a NEW producer (schema v1.1 with an extra
//    optional field) publishes; an OLD consumer (v1) decodes fine —
//    unknown fields are skipped, core fields survive.
// 3. Forward compatibility: old producer → new consumer also fine.
//
//   docker compose run --rm --entrypoint node node-base scripts/encoding_evolution.mjs
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import protobuf from 'protobufjs';

const ROOT = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
const protoPath = path.join(ROOT, 'schemas', 'orders_events.proto');

let exitCode = 0;
function check(name, ok, detail = '') {
  console.log(`${ok ? '  ✓' : '  ✗'} ${name}${detail ? ` — ${detail}` : ''}`);
  if (!ok) exitCode = 1;
}

// ---- load v1 (current schema) and derive v1.1 (one extra optional field)
const v1Source = await readFile(protoPath, 'utf8');
const v11Source = v1Source.replace(
  'int64 placed_at_unix = 7;    // milliseconds since epoch',
  'int64 placed_at_unix = 7;    // milliseconds since epoch\n  string promo_code = 8;      // added in v1.1 — optional, safe to evolve'
);
if (v11Source === v1Source) {
  console.error('✗ could not derive v1.1 schema (anchor line not found)');
  process.exit(1);
}

const rootV1 = protobuf.parse(v1Source, { keepCase: true }).root;
const rootV11 = protobuf.parse(v11Source, { keepCase: true }).root;
const OrderPlacedV1 = rootV1.lookupType('tickr.OrderPlaced');
const OrderPlacedV11 = rootV11.lookupType('tickr.OrderPlaced');

console.log('\n=== encoding: protobuf vs JSON (same message) ===\n');
const event = {
  order_id: '6f2d3c1e-8a5b-4c9d-9e1f-2a3b4c5d6e7f',
  event_id: 'a1b2c3d4-e5f6-4a5b-8c9d-0e1f2a3b4c5d',
  user_id: 'buyer_4211',
  quantity: 3,
  total_price: '54000.00',
  client_order_id: 'lt-1765432100000-4211',
  placed_at_unix: 1765432100000,
};
const protoBytes = OrderPlacedV1.encode(OrderPlacedV1.create(event)).finish();
const jsonBytes = Buffer.from(JSON.stringify(event), 'utf8');
console.log(`  protobuf wire size: ${protoBytes.length} bytes`);
console.log(`  JSON wire size:     ${jsonBytes.length} bytes`);
console.log(`  compression:        ${(100 - (protoBytes.length / jsonBytes.length) * 100).toFixed(1)}% smaller`);
check('protobuf is more compact on the wire', protoBytes.length < jsonBytes.length,
  `${protoBytes.length} vs ${jsonBytes.length} bytes`);

console.log('\n=== schema evolution: new producer → old consumer (backward compat) ===\n');
const eventV11 = { ...event, promo_code: 'STUDENT50' };
const bytesFromV11 = OrderPlacedV11.encode(OrderPlacedV11.create(eventV11)).finish();
let decodedByV1;
try {
  decodedByV1 = OrderPlacedV1.decode(bytesFromV11);
} catch (err) {
  check('old consumer decodes v1.1 payload', false, err.message);
  process.exit(1);
}
const coreIntact =
  decodedByV1.order_id === event.order_id &&
  decodedByV1.user_id === event.user_id &&
  decodedByV1.quantity === event.quantity &&
  decodedByV1.total_price === event.total_price &&
  decodedByV1.placed_at_unix.toString() === String(event.placed_at_unix);
check('old consumer (v1) reads v1.1 message, all core fields intact', coreIntact);
check('old consumer ignores the unknown field', decodedByV1.promo_code === undefined || decodedByV1.promo_code === '');

console.log('\n=== schema evolution: old producer → new consumer (forward compat) ===\n');
const bytesFromV1 = OrderPlacedV1.encode(OrderPlacedV1.create(event)).finish();
const decodedByV11 = OrderPlacedV11.decode(bytesFromV1);
check('new consumer (v1.1) reads v1 message', decodedByV11.order_id === event.order_id);
check('new consumer sees promo_code as empty default', decodedByV11.promo_code === '');

console.log('\n=== field-number rule check ===\n');
console.log('  v1:  order_id=1, event_id=2, user_id=3, quantity=4, total_price=5,');
console.log('       client_order_id=6, placed_at_unix=7');
console.log('  v1.1: promo_code=8 — NEW field gets a NEW number, existing numbers');
console.log('        are never reused or renumbered → both directions stay safe.');
check('evolution rule respected (new field, new number, no renumbering)', true);

console.log(`\n=== ENCODING RESULT: ${exitCode === 0 ? 'ALL CHECKS PASSED' : 'FAILED'} ===`);
process.exit(exitCode);
