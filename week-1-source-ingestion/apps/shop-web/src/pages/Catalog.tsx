import { useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { api, type Category, type Product, type Recommendation } from "../lib/api";
import { customerStore } from "../lib/session";
import { track } from "../lib/tracking";

function ProductCard({ product }: { product: Product }) {
  return (
    <Link to={`/products/${product.product_id}`} className="card">
      <div className="card-title">{product.name}</div>
      <div className="muted">{product.sku}</div>
      <div className="price">${Number(product.price_usd).toFixed(2)}</div>
    </Link>
  );
}

export default function Catalog() {
  const [categories, setCategories] = useState<Category[]>([]);
  const [products, setProducts] = useState<Product[]>([]);
  const [categoryId, setCategoryId] = useState<number | undefined>();
  const [query, setQuery] = useState("");
  const [offset, setOffset] = useState(0);
  const [recs, setRecs] = useState<Recommendation | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    api.categories().then(setCategories).catch((e: Error) => setError(e.message));
    const customer = customerStore.get();
    if (customer) api.recommendations(customer.customer_id).then(setRecs).catch(() => setRecs(null));
  }, []);

  useEffect(() => {
    api
      .products({ category_id: categoryId, q: query.length >= 2 ? query : undefined, offset })
      .then(setProducts)
      .catch((e: Error) => setError(e.message));
  }, [categoryId, query, offset]);

  const leaves = categories.filter((c) => c.parent_id !== null);

  return (
    <section>
      {recs && recs.products.length > 0 && (
        <div className="panel">
          <h2>Picked for you</h2>
          <p className="muted">Segment: {recs.segment}</p>
          <div className="grid">
            {recs.products.map((p) => (
              <ProductCard key={p.product_id} product={p} />
            ))}
          </div>
        </div>
      )}
      <div className="toolbar">
        <input
          placeholder="Search products"
          value={query}
          onChange={(e) => {
            setQuery(e.target.value);
            setOffset(0);
          }}
          onBlur={() => query.length >= 2 && track("search")}
        />
        <select
          value={categoryId ?? ""}
          onChange={(e) => {
            setCategoryId(e.target.value ? Number(e.target.value) : undefined);
            setOffset(0);
          }}
        >
          <option value="">All categories</option>
          {leaves.map((c) => (
            <option key={c.category_id} value={c.category_id}>
              {c.name}
            </option>
          ))}
        </select>
      </div>
      {error && <p className="error">{error}</p>}
      <div className="grid">
        {products.map((p) => (
          <ProductCard key={p.product_id} product={p} />
        ))}
      </div>
      <div className="pager">
        <button disabled={offset === 0} onClick={() => setOffset(Math.max(offset - 24, 0))}>
          Previous
        </button>
        <button disabled={products.length < 24} onClick={() => setOffset(offset + 24)}>
          Next
        </button>
      </div>
    </section>
  );
}
