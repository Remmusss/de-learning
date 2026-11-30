import { useEffect, useState } from "react";
import { Bar, BarChart, CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { api, type DailySales, type KpiPoint } from "../lib/api";

const REFRESH_MS = 15_000;

function Stat({ label, value }: { label: string; value: string }) {
  return (
    <div className="stat">
      <div className="muted">{label}</div>
      <div className="stat-value">{value}</div>
    </div>
  );
}

export default function Admin() {
  const [kpis, setKpis] = useState<KpiPoint[]>([]);
  const [daily, setDaily] = useState<DailySales[]>([]);
  const [errors, setErrors] = useState<string[]>([]);

  useEffect(() => {
    const load = () =>
      api
        .realtime(60)
        .then(setKpis)
        .catch((e: Error) => setErrors((prev) => [...new Set([...prev, `realtime: ${e.message}`])]));
    load();
    const timer = setInterval(load, REFRESH_MS);
    api
      .dailySales(30)
      .then(setDaily)
      .catch((e: Error) => setErrors((prev) => [...new Set([...prev, `daily sales: ${e.message}`])]));
    return () => clearInterval(timer);
  }, []);

  const lastHour = kpis.reduce(
    (acc, k) => ({ revenue: acc.revenue + k.revenue, purchases: acc.purchases + k.purchases }),
    { revenue: 0, purchases: 0 },
  );
  const series = kpis.map((k) => ({ ...k, minute: k.window_start.slice(11, 16) }));

  return (
    <section>
      <h1>Admin dashboard</h1>
      {errors.map((e) => (
        <p key={e} className="error">
          {e}
        </p>
      ))}
      <div className="stats">
        <Stat label="Revenue, last 60 min" value={`$${lastHour.revenue.toFixed(2)}`} />
        <Stat label="Purchases, last 60 min" value={String(lastHour.purchases)} />
        <Stat label="Active sessions, last minute" value={String(kpis.at(-1)?.active_sessions ?? 0)} />
      </div>
      <div className="panel">
        <h2>Real-time (Flink / Lambda, 1-minute windows)</h2>
        <ResponsiveContainer width="100%" height={260}>
          <LineChart data={series}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis dataKey="minute" />
            <YAxis />
            <Tooltip />
            <Line type="monotone" dataKey="active_sessions" stroke="#2563eb" dot={false} />
            <Line type="monotone" dataKey="add_to_cart" stroke="#16a34a" dot={false} />
            <Line type="monotone" dataKey="purchases" stroke="#dc2626" dot={false} />
          </LineChart>
        </ResponsiveContainer>
      </div>
      <div className="panel">
        <h2>Daily revenue, USD (dbt mart agg_daily_sales)</h2>
        <ResponsiveContainer width="100%" height={260}>
          <BarChart data={daily}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis dataKey="date_day" />
            <YAxis />
            <Tooltip />
            <Bar dataKey="revenue_usd" fill="#2563eb" />
          </BarChart>
        </ResponsiveContainer>
      </div>
    </section>
  );
}
