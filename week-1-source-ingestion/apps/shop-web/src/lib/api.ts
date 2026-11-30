export const API_URL: string = import.meta.env.VITE_API_URL ?? "http://localhost:8000";

export interface Category {
  category_id: number;
  name: string;
  parent_id: number | null;
}

export interface Product {
  product_id: string;
  sku: string;
  name: string;
  description: string | null;
  category_id: number;
  price_usd: string;
}

export interface ProductDetail extends Product {
  stock: number;
}

export interface CartItem {
  product_id: string;
  quantity: number;
}

export interface Cart {
  cart_id: string;
  session_id: string;
  status: string;
  items: CartItem[];
}

export interface Customer {
  customer_id: string;
  email: string;
  full_name: string;
  country_code: string;
  currency: string;
}

export interface Order {
  order_id: string;
  status: string;
  currency: string;
  subtotal: string;
  shipping_fee: string;
  total_amount: string;
  items: { product_id: string; quantity: number; unit_price: string }[];
}

export interface KpiPoint {
  window_start: string;
  active_sessions: number;
  add_to_cart: number;
  purchases: number;
  revenue: number;
}

export interface DailySales {
  date_day: string;
  orders: number;
  revenue_usd: number;
  avg_order_value_usd: number;
}

export interface Recommendation {
  segment: string;
  products: Product[];
}

export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_URL}${path}`, {
    ...init,
    headers: { "Content-Type": "application/json", ...init?.headers },
  });
  if (!res.ok) {
    const body = await res.json().catch(() => ({ detail: res.statusText }));
    throw new ApiError(res.status, typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail));
  }
  return res.json() as Promise<T>;
}

const post = <T>(path: string, body?: unknown) =>
  request<T>(path, { method: "POST", body: body === undefined ? undefined : JSON.stringify(body) });

export const api = {
  categories: () => request<Category[]>("/categories"),
  products: (params: { category_id?: number; q?: string; offset?: number }) => {
    const qs = new URLSearchParams({ limit: "24" });
    Object.entries(params).forEach(([k, v]) => v !== undefined && v !== "" && qs.set(k, String(v)));
    return request<Product[]>(`/products?${qs}`);
  },
  product: (id: string) => request<ProductDetail>(`/products/${id}`),
  createCart: (sessionId: string, customerId?: string) =>
    post<Cart>("/carts", { session_id: sessionId, customer_id: customerId }),
  cart: (id: string) => request<Cart>(`/carts/${id}`),
  addItem: (cartId: string, productId: string, quantity: number) =>
    post<Cart>(`/carts/${cartId}/items`, { product_id: productId, quantity }),
  removeItem: (cartId: string, productId: string) =>
    request<Cart>(`/carts/${cartId}/items/${productId}`, { method: "DELETE" }),
  signup: (body: unknown) => post<Customer>("/customers", body),
  checkout: (cartId: string, customerId: string) =>
    post<Order>("/orders", { cart_id: cartId, customer_id: customerId }),
  pay: (orderId: string, method: string) => post<Order>(`/orders/${orderId}/pay`, { method }),
  realtime: (minutes = 60) => request<KpiPoint[]>(`/analytics/realtime?minutes=${minutes}`),
  dailySales: (days = 30) => request<DailySales[]>(`/analytics/daily-sales?days=${days}`),
  recommendations: (customerId: string) => request<Recommendation>(`/recommendations/${customerId}`),
};
