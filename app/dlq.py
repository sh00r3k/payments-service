"""DLQ tooling: inspect and replay dead-lettered messages.

    python -m app.dlq list              # show what is in payments.new.dlq
    python -m app.dlq replay [--limit N]  # move messages back to payments.new

Replay is safe: processing is idempotent, so a payment that was already charged is not charged
again, the handler only finishes what is left (usually the webhook).
"""

import argparse
import asyncio
import json

import aio_pika

from app.broker import PAYMENTS_DLQ, PAYMENTS_NEW, payments_exchange
from app.config import get_settings


async def _open():
    connection = await aio_pika.connect_robust(get_settings().rabbit_url)
    channel = await connection.channel()
    queue = await channel.declare_queue(PAYMENTS_DLQ, durable=True, passive=True)
    exchange = await channel.get_exchange(payments_exchange.name)
    return connection, queue, exchange


def _decode(body: bytes):
    # Invalid messages are dead-lettered too, so the body may be anything.
    try:
        return json.loads(body)
    except ValueError:
        return body[:500].decode("utf-8", "replace")


async def list_messages(limit: int) -> list[dict]:
    connection, queue, _ = await _open()
    seen = []
    try:
        for _ in range(limit):
            message = await queue.get(fail=False, no_ack=False)
            if message is None:
                break
            death = (message.headers or {}).get("x-death") or [{}]
            seen.append(
                {
                    "message_id": message.message_id,
                    "body": _decode(message.body),
                    "reason": death[0].get("reason"),
                }
            )
        return seen
    finally:
        await connection.close()  # unacked messages go back to the DLQ untouched


async def replay(limit: int) -> int:
    connection, queue, exchange = await _open()
    moved = 0
    try:
        for _ in range(limit):
            message = await queue.get(fail=False, no_ack=False)
            if message is None:
                break
            await exchange.publish(
                aio_pika.Message(
                    body=message.body,
                    message_id=message.message_id,
                    content_type=message.content_type,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                ),
                routing_key=PAYMENTS_NEW,
            )
            await message.ack()  # removed from the DLQ only after it is back in the main queue
            moved += 1
        return moved
    finally:
        await connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("command", choices=["list", "replay"])
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()
    if args.command == "list":
        for item in asyncio.run(list_messages(args.limit)):
            print(json.dumps(item, ensure_ascii=False))
    else:
        print(f"replayed {asyncio.run(replay(args.limit))} message(s) to {PAYMENTS_NEW}")


if __name__ == "__main__":
    main()
