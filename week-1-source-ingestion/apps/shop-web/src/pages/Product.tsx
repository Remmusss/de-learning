import { useEffect, useState } from "react";
import { useParams } from "react-router-dom";
import { api, type ProductDetail } from "../lib/api";
import { currentCart } from "../lib/cart";
import { track } from "../lib/tracking";

export default function ProductPage() {
  const { productId = "" } = useParams();
  const [product, setProduct] = useState<ProductDetail | null>(null);
  const [quantity, setQuantity] = useState(1);
  const [message, setMessage] = useState<string | null>(null);

  useEffect(() => {
    api
      .product(productId)
      .then((p) => {
        setProduct(p);
        track("product_view", { product_id: p.product_id, price: Number(p.price_usd) });
      })
      .catch((e: Error) => setMessage(e.message));
  }, [productId]);

  async function addToCart() {
    if (!product) return;
    try {
      const cart = await currentCart();
      await api.addItem(cart.cart_id, product.product_id, quantity);
      track("add_to_cart", { product_id: product.product_id, price: Number(product.price_usd), quantity });
      setMessage("Added to cart");
    } catch (e) {
      setMessage((e as Error).message);
    }
  }

  if (!product) return <p>{message ?? "Loading..."}</p>;

  return (
    <section className="panel">
      <h1>{product.name}</h1>
      <p className="muted">{product.sku}</p>
      <p>{product.description}</p>
      <p className="price">${Number(product.price_usd).toFixed(2)}</p>
      <p className="muted">{product.stock > 0 ? `${product.stock} in stock` : "Out of stock"}</p>
      <div className="toolbar">
        <input
          type="number"
          min={1}
          max={20}
          value={quantity}
          onChange={(e) => setQuantity(Math.min(20, Math.max(1, Number(e.target.value))))}
        />
        <button className="primary" disabled={product.stock === 0} onClick={addToCart}>
          Add to cart
        </button>
      </div>
      {message && <p>{message}</p>}
    </section>
  );
}
