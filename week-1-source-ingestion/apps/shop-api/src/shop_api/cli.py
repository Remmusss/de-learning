import argparse
import json
import random
from decimal import Decimal

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from faker import Faker
from sqlalchemy import func, select

from shop_api.db import SessionLocal
from shop_api.models import Category, Inventory, Product
from shop_api.settings import get_settings

CATALOG = {
    "Electronics": ["Phones", "Laptops", "Audio", "Cameras"],
    "Home": ["Kitchen", "Furniture", "Decor"],
    "Fashion": ["Men", "Women", "Shoes"],
    "Sports": ["Fitness", "Outdoor"],
    "Books": ["Fiction", "Tech"],
}
PRICE_RANGE = {"Electronics": (49, 1999), "Home": (9, 899), "Fashion": (12, 249), "Sports": (8, 499), "Books": (6, 69)}
SUBJECTS = {"clickstream_event": "shop.clickstream.v1-value"}


def seed(products_per_leaf: int) -> None:
    fake = Faker()
    Faker.seed(42)
    rng = random.Random(42)
    with SessionLocal.begin() as db:
        if db.scalar(select(func.count()).select_from(Product)):
            print("catalog already seeded")
            return
        for root_name, leaves in CATALOG.items():
            root = Category(name=root_name)
            db.add(root)
            db.flush()
            low, high = PRICE_RANGE[root_name]
            for leaf_name in leaves:
                leaf = Category(name=f"{root_name} / {leaf_name}", parent_id=root.category_id)
                db.add(leaf)
                db.flush()
                for _ in range(products_per_leaf):
                    product = Product(
                        sku=f"{root_name[:3].upper()}-{fake.unique.bothify('####-????').upper()}",
                        name=f"{fake.color_name()} {fake.word().title()} {leaf_name.rstrip('s')}",
                        description=fake.sentence(nb_words=14),
                        category_id=leaf.category_id,
                        price_usd=Decimal(str(round(rng.uniform(low, high), 2))),
                    )
                    db.add(product)
                    db.flush()
                    db.add(Inventory(product_id=product.product_id, quantity=rng.randint(50, 500)))
    print("catalog seeded")


def register_schemas() -> None:
    settings = get_settings()
    client = SchemaRegistryClient({"url": settings.schema_registry_url})
    for contract, subject in SUBJECTS.items():
        schema = Schema(json.dumps(json.loads(settings.contract(contract))), "AVRO")
        if subject in client.get_subjects() and not client.test_compatibility(subject, schema):
            raise SystemExit(f"{subject}: new schema is not BACKWARD compatible")
        schema_id = client.register_schema(subject, schema, normalize_schemas=True)
        print(f"{subject} -> id {schema_id}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="shop-api")
    sub = parser.add_subparsers(dest="command", required=True)
    seed_cmd = sub.add_parser("seed")
    seed_cmd.add_argument("--products-per-leaf", type=int, default=30)
    sub.add_parser("register-schemas")
    args = parser.parse_args()
    if args.command == "seed":
        seed(args.products_per_leaf)
    else:
        register_schemas()


if __name__ == "__main__":
    main()
