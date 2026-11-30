import type { Customer } from "./api";

const SESSION_KEY = "ecom.session";
const CUSTOMER_KEY = "ecom.customer";
const CART_KEY = "ecom.cart";
const SESSION_TIMEOUT_MS = 30 * 60 * 1000;

interface StoredSession {
  id: string;
  lastSeen: number;
}

function read<T>(storage: Storage, key: string): T | null {
  try {
    const raw = storage.getItem(key);
    return raw ? (JSON.parse(raw) as T) : null;
  } catch {
    return null;
  }
}

function write(storage: Storage, key: string, value: unknown): void {
  try {
    storage.setItem(key, JSON.stringify(value));
  } catch {
    return;
  }
}

export function sessionId(): string {
  const now = Date.now();
  const current = read<StoredSession>(localStorage, SESSION_KEY);
  if (current && now - current.lastSeen < SESSION_TIMEOUT_MS) {
    write(localStorage, SESSION_KEY, { ...current, lastSeen: now });
    return current.id;
  }
  const fresh = { id: `web-${crypto.randomUUID().replaceAll("-", "")}`, lastSeen: now };
  write(localStorage, SESSION_KEY, fresh);
  localStorage.removeItem(CART_KEY);
  return fresh.id;
}

export const customerStore = {
  get: () => read<Customer>(localStorage, CUSTOMER_KEY),
  set: (customer: Customer) => write(localStorage, CUSTOMER_KEY, customer),
};

export const cartStore = {
  get: () => read<string>(localStorage, CART_KEY),
  set: (cartId: string) => write(localStorage, CART_KEY, cartId),
  clear: () => localStorage.removeItem(CART_KEY),
};
