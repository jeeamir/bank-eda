import json


def add(cur, topic: str, key: str, event: dict) -> None:
    """Called inside the same transaction as the business change."""
    cur.execute(
        """
        INSERT INTO outbox (event_id, topic, event_key, payload)
        VALUES (%s, %s, %s, %s)
        """,
        (event["event_id"], topic, key, json.dumps(event, default=str)),
    )


def fetch_unpublished(cur, limit: int) -> list[dict]:
    cur.execute(
        """
        SELECT event_id, topic, event_key, payload
        FROM outbox
        WHERE published_at IS NULL
        ORDER BY created_at
        LIMIT %s
        FOR UPDATE SKIP LOCKED
        """,
        (limit,),
    )
    return cur.fetchall()


def mark_published(cur, event_id) -> None:
    cur.execute("UPDATE outbox SET published_at = now() WHERE event_id = %s", (str(event_id),))
