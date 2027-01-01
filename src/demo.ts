import { orderPool, sagaPool } from './db';
import { createOrder, printOrders } from './services/orderService';
import { printSagaSummary } from './saga/sagaOrchestrator';

function sleep(ms: number): Promise<void> {
  return new Promise(r => setTimeout(r, ms));
}

function divider(label: string): void {
  console.log(`\n${'━'.repeat(60)}\n${label}\n${'━'.repeat(60)}`);
}

async function main(): Promise<void> {
  await orderPool.query('SELECT 1');
  await sagaPool.query('SELECT 1');
  console.log('[demo] databases connected ✓');
  console.log('[demo] make sure all 4 services are running before this\n');

  divider('Scenario 1: Happy Path');
  await createOrder('customer-alice', [
    { productId: 'PROD-001', quantity: 2, price: 50 },
    { productId: 'PROD-002', quantity: 1, price: 30 },
  ]);
  await sleep(5000);

  divider('Scenario 2: Insufficient Inventory  (PROD-003 stock=5, ordering 10)');
  await createOrder('customer-bob', [
    { productId: 'PROD-003', quantity: 10, price: 25 },
  ]);
  await sleep(5000);

  divider('Scenario 3: Payment Failure → Retry x2 → Compensation');
  await createOrder(
    'customer-charlie',
    [{ productId: 'PROD-001', quantity: 1, price: 200 }],
    { failPayment: true },
  );
  await sleep(12000);

  divider('Final State');
  await printOrders();
  await printSagaSummary();

  await orderPool.end();
  await sagaPool.end();
  process.exit(0);
}

main().catch(err => { console.error('[demo] Fatal:', err); process.exit(1); });
