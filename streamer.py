"""Price streamer: one upstream Coinbase feed, fanned out to many WebSocket clients."""
import asyncio
import functools
import json
import logging

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

UPSTREAM = "wss://ws-feed.exchange.coinbase.com"
PRODUCTS = ["BTC-USD", "ETH-USD", "SOL-USD"]
HOST, PORT = "localhost", 8765
QUEUE_SIZE = 100  # ticks buffered per client before the oldest are dropped

log = logging.getLogger("streamer")


class Client:
    def __init__(self):
        self.queue = asyncio.Queue(maxsize=QUEUE_SIZE)
        self.products = set(PRODUCTS)
        self.dropped = 0

    def offer(self, message):
        """Queue a message without ever blocking; a full queue loses its oldest entry."""
        if self.queue.full():
            self.queue.get_nowait()
            self.dropped += 1
        self.queue.put_nowait(message)


class Hub:
    """Tracks connected clients and the last tick seen for each product."""

    def __init__(self):
        self.clients = set()
        self.latest = {}

    def add(self):
        client = Client()
        self.clients.add(client)
        self.snapshot(client)
        return client

    def remove(self, client):
        self.clients.discard(client)

    def snapshot(self, client):
        """Send the last known price for each product the client follows."""
        for product in sorted(client.products):
            if product in self.latest:
                client.offer(self.latest[product])

    def publish(self, product, message):
        self.latest[product] = message
        for client in self.clients:
            if product in client.products:
                client.offer(message)


async def upstream(hub):
    """Read ticks from Coinbase forever, reconnecting with backoff when the link drops."""
    subscribe = json.dumps({"type": "subscribe", "product_ids": PRODUCTS, "channels": ["ticker"]})
    async for ws in connect(UPSTREAM):
        try:
            await ws.send(subscribe)
            log.info("Connected to %s", UPSTREAM)
            async for raw in ws:
                msg = json.loads(raw)
                if msg.get("type") == "error":
                    log.error("Upstream error: %s", msg.get("message"))
                if msg.get("type") != "ticker":
                    continue
                # Prices stay as strings so no precision is lost on the way through.
                tick = json.dumps({
                    "product": msg["product_id"],
                    "price": msg["price"],
                    "bid": msg.get("best_bid"),
                    "ask": msg.get("best_ask"),
                    "time": msg.get("time"),
                })
                hub.publish(msg["product_id"], tick)
        except ConnectionClosed:
            log.warning("Upstream connection closed; reconnecting")


async def send_loop(ws, client):
    try:
        while True:
            await ws.send(await client.queue.get())
    except ConnectionClosed:
        pass


async def handler(hub, ws):
    """One coroutine per client. A client may send {"products": [...]} to narrow its feed."""
    client = hub.add()
    sender = asyncio.create_task(send_loop(ws, client))
    log.info("Client connected (%d total)", len(hub.clients))
    try:
        async for raw in ws:
            try:
                wanted = json.loads(raw)["products"]
                unknown = [p for p in wanted if p not in PRODUCTS]
                if unknown or not wanted:
                    raise ValueError
            except (ValueError, KeyError, TypeError):
                client.offer(json.dumps({"error": f"Send {{\"products\": [...]}} using any of {PRODUCTS}."}))
                continue
            client.products = set(wanted)
            hub.snapshot(client)
    except ConnectionClosed:
        pass
    finally:
        hub.remove(client)
        sender.cancel()
        log.info("Client left (%d remain, %d ticks dropped)", len(hub.clients), client.dropped)


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    hub = Hub()
    async with serve(functools.partial(handler, hub), HOST, PORT):
        log.info("Serving on ws://%s:%d", HOST, PORT)
        await upstream(hub)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass