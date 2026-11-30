from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pyflink.common import Row, Types
from pyflink.common.time import Time
from pyflink.datastream import KeyedProcessFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
from pyflink.table import StreamTableEnvironment
from pyflink.table.expressions import col

from pipelines.common.config import Config
from pipelines.streaming.common import configure, jdbc_options, source_ddl

ABANDON_AFTER = timedelta(minutes=30)
OUTPUT = Types.ROW_NAMED(
    ["session_id", "user_id", "items", "cart_value", "last_event_ts", "detected_at"],
    [Types.STRING(), Types.STRING(), Types.INT(), Types.DOUBLE(), Types.SQL_TIMESTAMP(), Types.SQL_TIMESTAMP()],
)
ABANDON_AFTER_MS = int(ABANDON_AFTER.total_seconds() * 1000)
CART_STATE = Types.ROW_NAMED(
    ["user_id", "items", "cart_value", "last_event_ms"],
    [Types.STRING(), Types.INT(), Types.DOUBLE(), Types.LONG()],
)


class AbandonedCartDetector(KeyedProcessFunction):
    def open(self, runtime_context: RuntimeContext) -> None:
        descriptor = ValueStateDescriptor("cart", CART_STATE)
        descriptor.enable_time_to_live(StateTtlConfig.new_builder(Time.hours(6)).build())
        self.cart = runtime_context.get_state(descriptor)

    def process_element(self, event: Row, ctx: KeyedProcessFunction.Context):
        state = self.cart.value()
        user_id, items, value, last_ms = state if state is not None else (None, 0, 0.0, None)
        if last_ms is not None:
            ctx.timer_service().delete_event_time_timer(last_ms + ABANDON_AFTER_MS)
        if event.event_type == "purchase":
            self.cart.clear()
            return
        qty = event.quantity or 1
        price = event.price or 0.0
        if event.event_type == "add_to_cart":
            items, value = items + qty, value + price * qty
        else:
            items, value = max(items - qty, 0), max(value - price * qty, 0.0)
        last_ms = max(ctx.timestamp(), last_ms or 0)
        ctx.timer_service().register_event_time_timer(last_ms + ABANDON_AFTER_MS)
        self.cart.update(Row(event.user_id or user_id, items, value, last_ms))

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        state = self.cart.value()
        self.cart.clear()
        if state is None or state[1] <= 0:
            return
        user_id, items, value, last_ms = state
        yield Row(
            ctx.get_current_key(),
            user_id,
            items,
            round(value, 2),
            datetime.fromtimestamp(last_ms / 1000, tz=timezone.utc).replace(tzinfo=None),
            datetime.now(timezone.utc).replace(tzinfo=None),
        )


def sink_ddl(cfg: Config) -> str:
    return f"""
        CREATE TABLE cart_abandoned (
          session_id STRING,
          user_id STRING,
          items INT,
          cart_value DOUBLE,
          last_event_ts TIMESTAMP(3),
          detected_at TIMESTAMP(3),
          PRIMARY KEY (session_id) NOT ENFORCED
        ) WITH ({jdbc_options(cfg, "serving.cart_abandoned")})"""


def main() -> None:
    cfg = Config()
    env = StreamExecutionEnvironment.get_execution_environment()
    t_env = StreamTableEnvironment.create(env)
    configure(t_env, "cart_abandoned")
    t_env.execute_sql(source_ddl(cfg, "flink-cart-abandoned"))
    t_env.execute_sql(sink_ddl(cfg))

    events = t_env.to_data_stream(
        t_env.from_path("clickstream")
        .where(col("event_type").in_("add_to_cart", "remove_from_cart", "purchase"))
        .select(col("session_id"), col("user_id"), col("event_type"), col("price"), col("quantity"), col("event_ts"))
    )
    abandoned = (
        events.key_by(lambda e: e.session_id, key_type=Types.STRING())
        .process(AbandonedCartDetector(), output_type=OUTPUT)
        .name("detect_abandoned_carts")
    )
    t_env.from_data_stream(abandoned).execute_insert("cart_abandoned")


if __name__ == "__main__":
    main()
