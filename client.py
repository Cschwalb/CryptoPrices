import asyncio
import json

from websockets.asyncio.client import connect


async def main():
    async with connect("ws://localhost:8765") as ws:
        await ws.send(json.dumps({"products": ["BTC-USD", "ETH-USD"]}))
        async for raw in ws:
            tick = json.loads(raw)
            if "error" in tick:
                print("Error:", tick["error"])
            else:
                print(f'{tick["product"]:8} {tick["price"]:>12}  bid {tick["bid"]}  ask {tick["ask"]}')


asyncio.run(main())