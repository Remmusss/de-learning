import os
import uuid

import httpx
import pytest

pytestmark = pytest.mark.integration

API = os.getenv("ECOM_SHOP_API_URL", "http://localhost:8000")


@pytest.fixture(scope="module")
def client() -> httpx.Client:
    with httpx.Client(base_url=API, timeout=10) as c:
        yield c


def signup(client: httpx.Client) -> dict:
    resp = client.post(
        "/customers",
        json={
            "email": f"it-{uuid.uuid4().hex[:10]}@example.com",
            "full_name": "Integration Test",
            "country_code": "SG",
            "address": {"line1": "1 Test St", "city": "Singapore", "country_code": "SG"},
        },
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


def test_checkout_decrements_stock_and_cancel_restocks(client: httpx.Client) -> None:
    customer = signup(client)
    product = client.get("/products", params={"limit": 1}).json()[0]
    stock_before = client.get(f"/products/{product['product_id']}").json()["stock"]

    cart = client.post("/carts", json={"session_id": f"it-{uuid.uuid4().hex}"}).json()
    client.post(f"/carts/{cart['cart_id']}/items", json={"product_id": product["product_id"], "quantity": 2})
    order = client.post("/orders", json={"cart_id": cart["cart_id"], "customer_id": customer["customer_id"]})
    assert order.status_code == 201, order.text
    body = order.json()
    assert body["currency"] == "SGD"
    assert client.get(f"/products/{product['product_id']}").json()["stock"] == stock_before - 2

    assert client.post(f"/orders/{body['order_id']}/pay", json={"method": "card"}).json()["status"] == "paid"
    assert client.post(f"/orders/{body['order_id']}/cancel").json()["status"] == "cancelled"
    assert client.get(f"/products/{product['product_id']}").json()["stock"] == stock_before


def test_invalid_transition_is_rejected(client: httpx.Client) -> None:
    customer = signup(client)
    product = client.get("/products", params={"limit": 1, "offset": 1}).json()[0]
    cart = client.post("/carts", json={"session_id": f"it-{uuid.uuid4().hex}"}).json()
    client.post(f"/carts/{cart['cart_id']}/items", json={"product_id": product["product_id"], "quantity": 1})
    order = client.post("/orders", json={"cart_id": cart["cart_id"], "customer_id": customer["customer_id"]}).json()
    resp = client.post(f"/orders/{order['order_id']}/ship")
    assert resp.status_code == 409


def test_converted_cart_cannot_be_checked_out_twice(client: httpx.Client) -> None:
    customer = signup(client)
    product = client.get("/products", params={"limit": 1, "offset": 2}).json()[0]
    cart = client.post("/carts", json={"session_id": f"it-{uuid.uuid4().hex}"}).json()
    client.post(f"/carts/{cart['cart_id']}/items", json={"product_id": product["product_id"], "quantity": 1})
    payload = {"cart_id": cart["cart_id"], "customer_id": customer["customer_id"]}
    assert client.post("/orders", json=payload).status_code == 201
    assert client.post("/orders", json=payload).status_code == 409
