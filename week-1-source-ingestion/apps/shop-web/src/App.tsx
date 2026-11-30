import { lazy, Suspense, useEffect } from "react";
import { Link, NavLink, Route, Routes, useLocation } from "react-router-dom";
import { track } from "./lib/tracking";
import CartPage from "./pages/Cart";
import Catalog from "./pages/Catalog";
import Checkout from "./pages/Checkout";
import ProductPage from "./pages/Product";

const Admin = lazy(() => import("./pages/Admin"));

export default function App() {
  const location = useLocation();

  useEffect(() => {
    if (!location.pathname.startsWith("/admin") && !location.pathname.startsWith("/products/")) {
      track("page_view");
    }
  }, [location.pathname]);

  return (
    <>
      <header className="topbar">
        <Link to="/" className="brand">
          Ecom Shop
        </Link>
        <nav>
          <NavLink to="/">Catalog</NavLink>
          <NavLink to="/cart">Cart</NavLink>
          <NavLink to="/admin">Admin</NavLink>
        </nav>
      </header>
      <main className="container">
        <Routes>
          <Route path="/" element={<Catalog />} />
          <Route path="/products/:productId" element={<ProductPage />} />
          <Route path="/cart" element={<CartPage />} />
          <Route path="/checkout" element={<Checkout />} />
          <Route
            path="/admin"
            element={
              <Suspense fallback={<p>Loading...</p>}>
                <Admin />
              </Suspense>
            }
          />
        </Routes>
      </main>
    </>
  );
}
