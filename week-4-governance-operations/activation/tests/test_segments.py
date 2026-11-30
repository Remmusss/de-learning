from unittest.mock import MagicMock, patch

from activation.segments_to_postgres import main, sync


def test_empty_mart_never_wipes_serving_table() -> None:
    with (
        patch("activation.segments_to_postgres.read_trino", return_value=[]),
        patch("activation.segments_to_postgres.sync") as sync_mock,
    ):
        main([])
    sync_mock.assert_not_called()


def test_sync_splits_recommendations_and_deletes_stale_rows() -> None:
    cursor = MagicMock()
    cursor.rowcount = 2
    conn = MagicMock()
    conn.__enter__.return_value = conn
    conn.cursor.return_value.__enter__.return_value = cursor
    rows = [
        {
            "customer_id": "c1",
            "segment": "champions",
            "recency_days": "1",
            "frequency": "4",
            "monetary_usd": "900.00",
            "recommended_product_ids": "p1,p2",
        }
    ]
    with patch("psycopg.connect", return_value=conn):
        upserted, deleted = sync(rows, "postgresql://x")
    params = cursor.executemany.call_args.args[1]
    assert params[0][5] == ["p1", "p2"]
    assert (upserted, deleted) == (1, 2)
    assert cursor.execute.call_args.args[1] == (["c1"],)
