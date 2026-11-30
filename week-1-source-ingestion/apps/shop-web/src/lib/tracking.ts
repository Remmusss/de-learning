import { API_URL } from "./api";
import { customerStore, sessionId } from "./session";

export type EventType =
  | "page_view"
  | "product_view"
  | "search"
  | "add_to_cart"
  | "remove_from_cart"
  | "checkout_start"
  | "purchase";

interface TrackFields {
  product_id?: string;
  order_id?: string;
  price?: number;
  quantity?: number;
}

const FLUSH_INTERVAL_MS = 3000;
const MAX_BATCH = 20;
let queue: Record<string, unknown>[] = [];

function send(events: Record<string, unknown>[], keepalive: boolean): void {
  fetch(`${API_URL}/events`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ events }),
    keepalive,
  }).catch(() => {
    queue = [...events, ...queue].slice(0, 500);
  });
}

export function flush(keepalive = false): void {
  if (queue.length === 0) return;
  const batch = queue;
  queue = [];
  send(batch, keepalive);
}

export function track(eventType: EventType, fields: TrackFields = {}): void {
  queue.push({
    event_id: crypto.randomUUID(),
    event_type: eventType,
    session_id: sessionId(),
    user_id: customerStore.get()?.customer_id ?? null,
    page: window.location.pathname,
    referrer: document.referrer || null,
    user_agent: navigator.userAgent,
    event_ts: new Date().toISOString(),
    ...fields,
  });
  if (queue.length >= MAX_BATCH) flush();
}

setInterval(() => flush(), FLUSH_INTERVAL_MS);
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "hidden") flush(true);
});
