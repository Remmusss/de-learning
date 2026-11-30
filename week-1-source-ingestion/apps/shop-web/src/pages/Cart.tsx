import { useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { api, type Cart, type ProductDetail } from "../lib/api";
import { currentCart } from "../lib/cart";
import { track } from "../lib/tracking";

export default function CartPage() {
  const [cart, setCart] = useState<Cart | null>(null);
  const [products, setProducts] = useState<Record<string, ProductDetail>>({});
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    currentCart()
      .then(setCart)
      .catch((e: Error) => setError(e.message));
  }, []);

  useEffect(() => {
    if (!cart) return;
    const missing = cart.items.filter((i) => !products[i.product_id]);
    if (missing.length === 0) return;
    Promise.all(missing.map((i) => api.product(i.product_id))).then((loaded) =>
      setProducts((prev) => ({ ...prev, ...Object.fromEntries(loaded.map((p) => [p.product_id, p])) })),
    );
  }, [cart, products]);

  async function remove(productId: string) {
    if (!cart) return;
    const item = cart.items.find((i) => i.product_id === productId);
    setCart(await api.removeItem(cart.cart_id, productId));
    track("remove_from_cart", {
      product_id: productId,
      quantity: item?.quantity,
      price: Number(products[productId]?.price_usd ?? 0),
    });
  }

  if (error) return <p className="error">{error}</p>;
  if (!cart) return <p>Loading...</p>;

  const total = cart.items.reduce((sum, i) => sum + Number(products[i.product_id]?.price_usd ?? 0) * i.quantity, 0);

  return (
    <section className="panel">
      <h1>Your cart</h1>
      {cart.items.length === 0 ? (
        <p>
          Cart is empty. <Link to="/">Browse products</Link>
        </p>
      ) : (
        <>
          <table>
            <tbody>
              {cart.items.map((i) => (
                <tr key={i.product_id}>
                  <td>{products[i.product_id]?.name ?? i.product_id}</td>
                  <td>x{i.quantity}</td>
                  <td>${(Number(products[i.product_id]?.price_usd ?? 0) * i.quantity).toFixed(2)}</td>
                  <td>
                    <button onClick={() => remove(i.product_id)}>Remove</button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <p className="price">Total: ${total.toFixed(2)} (USD, charged in your local currency)</p>
          <Link className="button primary" to="/checkout">
            Checkout
          </Link>
        </>
      )}
    </section>
  );
}
