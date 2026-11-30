import { useEffect, useState, type FormEvent } from "react";
import { Link } from "react-router-dom";
import { api, type Customer, type Order } from "../lib/api";
import { currentCart } from "../lib/cart";
import { cartStore, customerStore } from "../lib/session";
import { track } from "../lib/tracking";

const COUNTRIES = ["US", "DE", "FR", "GB", "SG", "JP", "TH"];

export default function Checkout() {
  const [customer, setCustomer] = useState<Customer | null>(customerStore.get());
  const [order, setOrder] = useState<Order | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => track("checkout_start"), []);

  async function signup(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const form = new FormData(e.currentTarget);
    const country = String(form.get("country_code"));
    try {
      const created = await api.signup({
        email: form.get("email"),
        full_name: form.get("full_name"),
        country_code: country,
        marketing_opt_in: form.get("marketing_opt_in") === "on",
        address: { line1: form.get("line1"), city: form.get("city"), country_code: country },
      });
      customerStore.set(created);
      setCustomer(created);
    } catch (err) {
      setError((err as Error).message);
    }
  }

  async function placeOrder() {
    if (!customer) return;
    setBusy(true);
    setError(null);
    try {
      const cart = await currentCart();
      const created = await api.checkout(cart.cart_id, customer.customer_id);
      const paid = await api.pay(created.order_id, "card");
      cartStore.clear();
      const usdTotal = await Promise.all(paid.items.map((i) => api.product(i.product_id))).then((ps) =>
        ps.reduce((sum, p, idx) => sum + Number(p.price_usd) * paid.items[idx].quantity, 0),
      );
      track("purchase", { order_id: paid.order_id, price: Math.round(usdTotal * 100) / 100 });
      setOrder(paid);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setBusy(false);
    }
  }

  if (order) {
    return (
      <section className="panel">
        <h1>Thank you!</h1>
        <p>
          Order <code>{order.order_id}</code> is <strong>{order.status}</strong>.
        </p>
        <p className="price">
          {order.total_amount} {order.currency}
        </p>
        <Link to="/">Continue shopping</Link>
      </section>
    );
  }

  return (
    <section className="panel">
      <h1>Checkout</h1>
      {error && <p className="error">{error}</p>}
      {customer ? (
        <>
          <p>
            Signed in as {customer.full_name} ({customer.email}), paying in {customer.currency}.
          </p>
          <button className="primary" disabled={busy} onClick={placeOrder}>
            {busy ? "Placing order..." : "Place order and pay"}
          </button>
        </>
      ) : (
        <form className="form" onSubmit={signup}>
          <input name="full_name" placeholder="Full name" required />
          <input name="email" type="email" placeholder="Email" required />
          <input name="line1" placeholder="Address" required />
          <input name="city" placeholder="City" required />
          <select name="country_code" defaultValue="SG">
            {COUNTRIES.map((c) => (
              <option key={c}>{c}</option>
            ))}
          </select>
          <label>
            <input name="marketing_opt_in" type="checkbox" /> Send me offers
          </label>
          <button className="primary" type="submit">
            Continue
          </button>
        </form>
      )}
    </section>
  );
}
