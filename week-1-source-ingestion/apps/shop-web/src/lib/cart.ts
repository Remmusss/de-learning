import { api, type Cart } from "./api";
import { cartStore, customerStore, sessionId } from "./session";

export async function currentCart(): Promise<Cart> {
  const cartId = cartStore.get();
  if (cartId) {
    const cart = await api.cart(cartId).catch(() => null);
    if (cart && cart.status === "open") return cart;
  }
  const cart = await api.createCart(sessionId(), customerStore.get()?.customer_id);
  cartStore.set(cart.cart_id);
  return cart;
}
