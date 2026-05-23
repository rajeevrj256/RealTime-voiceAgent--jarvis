import argparse
import asyncio
import os
import random

import websockets


async def receive_until(websocket, expected_type):
    while True:
        event = await websocket.recv()
        print("SERVER:", event)
        if f'"type":"{expected_type}"' in event or f"'type': '{expected_type}'" in event:
            return event


async def main() -> None:
    parser = argparse.ArgumentParser(description="Smoke test the Jarvis Java audio WebSocket gateway.")
    parser.add_argument("--uri", default="ws://localhost:8080/ws/audio")
    parser.add_argument("--chunks", type=int, default=5)
    parser.add_argument("--chunk-bytes", type=int, default=3200)
    parser.add_argument("--delay-ms", type=int, default=100)
    args = parser.parse_args()

    print(f"Connecting to {args.uri}")

    async with websockets.connect(args.uri) as websocket:
        await receive_until(websocket, "session_started")

        await websocket.send("ping")
        await receive_until(websocket, "pong")

        for index in range(1, args.chunks + 1):
            audio_bytes = random.randbytes(args.chunk_bytes) if hasattr(random, "randbytes") else os.urandom(args.chunk_bytes)
            await websocket.send(audio_bytes)
            print(f"Sent binary chunk {index} ({args.chunk_bytes} bytes)")
            await receive_until(websocket, "audio_chunk_ack")
            await asyncio.sleep(args.delay_ms / 1000)


if __name__ == "__main__":
    asyncio.run(main())
