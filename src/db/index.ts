import { Pool } from 'pg';

const BASE = 'postgresql://postgres:postgres@localhost:5432';

export const orderPool     = new Pool({ connectionString: `${BASE}/order_db`,     max: 10 });
export const inventoryPool = new Pool({ connectionString: `${BASE}/inventory_db`, max: 10 });
export const paymentPool   = new Pool({ connectionString: `${BASE}/payment_db`,   max: 10 });
export const sagaPool      = new Pool({ connectionString: `${BASE}/saga_db`,      max: 10 });

export async function connectAll(): Promise<void> {
  for (const [name, pool] of [
    ['order_db',     orderPool],
    ['inventory_db', inventoryPool],
    ['payment_db',   paymentPool],
    ['saga_db',      sagaPool],
  ] as [string, Pool][]) {
    await pool.query('SELECT 1');
    console.log(`[DB] ${name} connected ✓`);
  }
}
