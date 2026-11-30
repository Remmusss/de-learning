import asyncio
import logging
import random
import time
from typing import Any

import httpx
from faker import Faker
from pydantic_settings import BaseSettings, SettingsConfigDict

from simulator.behavior import COUNTRIES, Funnel, Session, new_session, pick_products, zipf_weights

log = logging.getLogger("simulator")


class SimSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ECOM_", env_file=".env", extra="ignore")
    shop_api_url: str = "http://localhost:8000"
    sim_users: int = 50
    sim_duration_s: int = 600
    sim_think_s: float = 1.5
    sim_seed: int | None = None


class Simulator:
    def __init__(self, settings: SimSettings) -> None:
        self.settings = settings
        self.rng = random.Random(settings.sim_seed)
        self.fake = Faker()
        self.funnel = Funnel()
        self.customers: list[dict[str, Any]] = []
        self.paid_orders: asyncio.Queue[str] = asyncio.Queue()
        self.stats = {"sessions": 0, "orders": 0, "events": 0, "errors": 0}

    async def _call(self, client: httpx.AsyncClient, method: str, url: str, **kw: Any) -> httpx.Response | None:
        try:
            resp = await client.request(method, url, **kw)
            if resp.status_code >= 400:
                self.stats["errors"] += 1
                log.debug("%s %s -> %s %s", method, url, resp.status_code, resp.text)
                return None
            return resp
        except httpx.HTTPError as exc:
            self.stats["errors"] += 1
            log.warning("%s %s failed: %s", method, url, exc)
            return None

    async def load_catalog(self, client: httpx.AsyncClient) -> list[dict]:
        products: list[dict] = []
        offset = 0
        while True:
            page = (await client.get("/products", params={"limit": 100, "offset": offset})).json()
            products.extend(page)
            if len(page) < 100:
                break
            offset += 100
        self.rng.shuffle(products)
        return products

    async def signup(self, client: httpx.AsyncClient) -> dict | None:
        country = self.rng.choice(COUNTRIES)
        resp = await self._call(
            client,
            "POST",
            "/customers",
            json={
                "email": f"{self.fake.user_name()}.{self.rng.randint(1, 10**9)}@{self.fake.free_email_domain()}",
                "full_name": self.fake.name(),
                "phone": self.fake.msisdn(),
                "country_code": country,
                "marketing_opt_in": self.rng.random() < 0.4,
                "address": {
                    "line1": self.fake.street_address(),
                    "city": self.fake.city(),
                    "postal_code": self.fake.postcode(),
                    "country_code": country,
                },
            },
        )
        return resp.json() if resp else None

    async def flush_events(self, client: httpx.AsyncClient, session: Session) -> None:
        events = session.drain()
        if events and await self._call(client, "POST", "/events", json={"events": events}):
            self.stats["events"] += len(events)

    async def run_session(self, client: httpx.AsyncClient, products: list[dict], weights: list[float]) -> None:
        s = new_session(self.rng, self.funnel)
        self.stats["sessions"] += 1
        customer = self.rng.choice(self.customers) if self.customers and self.rng.random() < 0.6 else None
        if customer:
            s.user_id = customer["customer_id"]
        s.track("page_view", "/")
        if self.rng.random() < 0.3:
            s.track("search", "/search")

        cart_id: str | None = None
        for product in pick_products(self.rng, products, weights, self.rng.randint(1, 6)):
            if self.rng.random() > self.funnel.view_product:
                continue
            price = float(product["price_usd"])
            s.track("product_view", f"/products/{product['product_id']}", product_id=product["product_id"], price=price)
            await asyncio.sleep(self.rng.expovariate(1 / self.settings.sim_think_s))
            if self.rng.random() < self.funnel.add_to_cart:
                if cart_id is None:
                    cart = await self._call(client, "POST", "/carts", json={"session_id": s.session_id})
                    if cart is None:
                        continue
                    cart_id = cart.json()["cart_id"]
                qty = self.rng.choices([1, 2, 3], weights=[80, 15, 5])[0]
                if await self._call(
                    client,
                    "POST",
                    f"/carts/{cart_id}/items",
                    json={"product_id": product["product_id"], "quantity": qty},
                ):
                    s.track("add_to_cart", "/cart", product_id=product["product_id"], price=price, quantity=qty)
        await self.flush_events(client, s)

        if cart_id is None or self.rng.random() > self.funnel.checkout:
            await self.flush_events(client, s)
            return
        if customer is None:
            customer = await self.signup(client)
            if customer is None:
                return
            self.customers.append(customer)
            s.user_id = customer["customer_id"]
        s.track("checkout_start", "/checkout")
        resp = await self._call(
            client, "POST", "/orders", json={"cart_id": cart_id, "customer_id": customer["customer_id"]}
        )
        if resp is None:
            await self.flush_events(client, s)
            return
        order = resp.json()
        self.stats["orders"] += 1
        if self.rng.random() < self.funnel.pay:
            succeed = self.rng.random() > self.funnel.payment_fails
            method = self.rng.choice(["card", "card", "wallet", "bank_transfer", "cod"])
            paid = await self._call(
                client, "POST", f"/orders/{order['order_id']}/pay", json={"method": method, "succeed": succeed}
            )
            if paid and paid.json()["status"] == "paid":
                order_usd = sum(
                    float(next(p["price_usd"] for p in products if p["product_id"] == i["product_id"])) * i["quantity"]
                    for i in order["items"]
                )
                s.track("purchase", "/checkout/success", order_id=order["order_id"], price=round(order_usd, 2))
                await self.paid_orders.put(order["order_id"])
        await self.flush_events(client, s)

    async def maybe_update_profile(self, client: httpx.AsyncClient) -> None:
        if not self.customers or self.rng.random() > 0.05:
            return
        customer = self.rng.choice(self.customers)
        patch = self.rng.choice(
            [
                {"loyalty_tier": self.rng.choice(["silver", "gold", "platinum"])},
                {"country_code": self.rng.choice(COUNTRIES)},
                {"marketing_opt_in": self.rng.random() < 0.5},
            ]
        )
        await self._call(client, "PATCH", f"/customers/{customer['customer_id']}", json=patch)

    async def fulfillment(self, client: httpx.AsyncClient, deadline: float) -> None:
        while time.monotonic() < deadline:
            try:
                order_id = await asyncio.wait_for(self.paid_orders.get(), timeout=5)
            except TimeoutError:
                continue
            await asyncio.sleep(self.rng.uniform(1, 10))
            if self.rng.random() < self.funnel.cancel_after_pay:
                await self._call(client, "POST", f"/orders/{order_id}/cancel")
                continue
            if await self._call(client, "POST", f"/orders/{order_id}/ship"):
                await asyncio.sleep(self.rng.uniform(1, 10))
                await self._call(client, "POST", f"/orders/{order_id}/deliver")

    async def user_loop(
        self, client: httpx.AsyncClient, products: list[dict], weights: list[float], deadline: float
    ) -> None:
        while time.monotonic() < deadline:
            await self.run_session(client, products, weights)
            await self.maybe_update_profile(client)
            await asyncio.sleep(self.rng.expovariate(1 / (self.settings.sim_think_s * 2)))

    async def run(self) -> None:
        limits = httpx.Limits(max_connections=self.settings.sim_users * 2)
        async with httpx.AsyncClient(base_url=self.settings.shop_api_url, timeout=15, limits=limits) as client:
            products = await self.load_catalog(client)
            if not products:
                raise SystemExit("catalog is empty, run `shop-api seed` first")
            weights = zipf_weights(len(products))
            deadline = time.monotonic() + self.settings.sim_duration_s
            tasks = [self.user_loop(client, products, weights, deadline) for _ in range(self.settings.sim_users)]
            tasks.append(self.fulfillment(client, deadline + 30))
            reporter = asyncio.create_task(self.report())
            await asyncio.gather(*tasks)
            reporter.cancel()
        log.info("done %s", self.stats)

    async def report(self) -> None:
        while True:
            await asyncio.sleep(15)
            log.info("progress %s", self.stats)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(Simulator(SimSettings()).run())


if __name__ == "__main__":
    main()
