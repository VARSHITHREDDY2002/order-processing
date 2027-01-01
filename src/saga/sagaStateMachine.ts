import { SagaState, EventType } from '../shared/types';

interface Transition {
  from: SagaState;
  event: EventType;
  to: SagaState;
}

// Explicit transition table — every valid state/event pair is listed.
// Any pair NOT in this table is illegal and returns null.
const TRANSITIONS: Transition[] = [
  { from: 'STARTED',                 event: 'ORDER_CREATED',                to: 'AWAITING_INVENTORY'       },
  { from: 'AWAITING_INVENTORY',      event: 'INVENTORY_RESERVED',            to: 'AWAITING_PAYMENT'         },
  { from: 'AWAITING_INVENTORY',      event: 'INVENTORY_RESERVATION_FAILED',  to: 'FAILED'                   },
  { from: 'AWAITING_PAYMENT',        event: 'PAYMENT_PROCESSED',             to: 'COMPLETED'                },
  { from: 'AWAITING_PAYMENT',        event: 'PAYMENT_FAILED',                to: 'COMPENSATING_INVENTORY'   },
  { from: 'COMPENSATING_INVENTORY',  event: 'INVENTORY_RELEASED',            to: 'COMPENSATED'              },
];

export function getNextState(current: SagaState, event: EventType): SagaState | null {
  return TRANSITIONS.find(t => t.from === current && t.event === event)?.to ?? null;
}

export function isTerminal(state: SagaState): boolean {
  return state === 'COMPLETED' || state === 'FAILED' || state === 'COMPENSATED';
}
