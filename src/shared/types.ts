import { v4 as uuidv4 } from 'uuid';

// ─── Event Types ─────────────────────────────────────────────────────────────

export type EventType =
  | 'ORDER_CREATED'
  | 'RESERVE_INVENTORY'
  | 'INVENTORY_RESERVED'
  | 'INVENTORY_RESERVATION_FAILED'
  | 'RELEASE_INVENTORY'
  | 'INVENTORY_RELEASED'
  | 'PROCESS_PAYMENT'
  | 'PAYMENT_PROCESSED'
  | 'PAYMENT_FAILED'
  | 'ORDER_CONFIRMED'
  | 'ORDER_FAILED';

export interface DomainEvent {
  eventId: string;
  type: EventType;
  sagaId: string;
  orderId: string;
  payload: Record<string, unknown>;
  timestamp: Date;
}

export function buildEvent(
  type: EventType,
  sagaId: string,
  orderId: string,
  payload: Record<string, unknown>,
): DomainEvent {
  return { eventId: uuidv4(), type, sagaId, orderId, payload, timestamp: new Date() };
}

// ─── Domain Models ───────────────────────────────────────────────────────────

export interface OrderItem {
  productId: string;
  quantity: number;
  price: number;
}

export interface Order {
  id: string;
  customerId: string;
  items: OrderItem[];
  totalAmount: number;
  status: 'PENDING' | 'CONFIRMED' | 'FAILED';
  createdAt: Date;
}

export type SagaState =
  | 'STARTED'
  | 'AWAITING_INVENTORY'
  | 'AWAITING_PAYMENT'
  | 'COMPENSATING_INVENTORY'
  | 'COMPLETED'
  | 'FAILED'
  | 'COMPENSATED';

export interface SagaInstance {
  id: string;
  orderId: string;
  state: SagaState;
  items: OrderItem[];
  totalAmount: number;
  failPayment: boolean;
  reservationId?: string;
  paymentId?: string;
  retryCount: number;
  maxRetries: number;
  createdAt: Date;
  updatedAt: Date;
}

export interface InventoryItem {
  productId: string;
  stock: number;
  reserved: number;
}

export interface Reservation {
  id: string;
  orderId: string;
  items: OrderItem[];
  status: 'ACTIVE' | 'RELEASED';
}

export interface Payment {
  id: string;
  orderId: string;
  amount: number;
  status: 'PROCESSED' | 'REFUNDED';
}

