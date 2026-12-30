"""One BOSP/1 session. `publish(channel, frame)` returns a future that resolves once durable."""

import asyncio
import json
import struct
import time
from collections.abc import Awaitable, Callable

from sequencer import Channel

WINDOW = 200  # credit per channel; bounds unacknowledged frames in memory
Publish = Callable[[str, dict], Awaitable[asyncio.Future]]


def encode(message: dict) -> bytes:
    body = json.dumps(message).encode()
    return struct.pack(">I", len(body)) + body


async def read(stream: asyncio.StreamReader, timeout: float) -> dict:
    async with asyncio.timeout(timeout):
        (size,) = struct.unpack(">I", await stream.readexactly(4))
        if size > 65536:
            raise ConnectionError("frame too large")
        return json.loads(await stream.readexactly(size))


async def run_session(host: str, port: int, secret: str, resume: dict[str, int],
                      publish: Publish, log: Callable[..., None]) -> None:
    stream, writer = await asyncio.open_connection(host, port)

    def send(type_: str, **fields) -> None:
        writer.write(encode({"type": type_, **fields}))

    try:
        send("LOGON", client_id="bo-ledger", secret=secret, resume=resume)
        ack = await read(stream, 10)
        if ack["type"] != "LOGON_ACK":
            raise ConnectionError(f"logon rejected: {ack.get('reason')}")
        epoch, beat = ack["session_epoch"], ack["heartbeat_ms"] / 1000
        log("logged_on", session_epoch=epoch)
        now = time.monotonic()
        channels = {m: Channel(resume.get(m, 0), now) for m in ack["channels"]}
        owed = dict.fromkeys(channels, 0)
        failed: asyncio.Future = asyncio.get_running_loop().create_future()
        for name in channels:
            send("CREDIT", channel=name, n=WINDOW)

        def acked(name: str, future: asyncio.Future) -> None:
            # Credit is returned only after the broker has the frame.
            if future.cancelled() or future.exception():
                if not failed.done():
                    failed.set_exception(ConnectionError("publish failed"))
                return
            owed[name] += 1
            if owed[name] >= WINDOW // 4 and not writer.is_closing():
                send("CREDIT", channel=name, n=owed[name])
                owed[name] = 0

        def resend(name: str, from_seq: int | None) -> None:
            if from_seq is not None:
                send("RESEND", channel=name, from_seq=from_seq)

        async def receive() -> None:
            while True:
                frame = await read(stream, 2 * beat)
                kind = frame["type"]
                if kind == "TEST_REQUEST":
                    send("HEARTBEAT", test_req_id=frame["test_req_id"])
                elif kind == "LOGOUT":
                    raise ConnectionError(f"logout: {frame['reason']}")
                elif kind in ("DATA", "NOTICE", "GAP_FILL"):
                    name = frame["channel"]
                    fresh, from_seq = channels[name].accept(frame, time.monotonic())
                    resend(name, from_seq)
                    if fresh:
                        future = await publish(name, frame)
                        future.add_done_callback(lambda f, n=name: acked(n, f))
                    else:
                        # Discarded frames used credit too; hand it straight back.
                        done = asyncio.get_running_loop().create_future()
                        done.set_result(None)
                        acked(name, done)

        async def keep_alive() -> None:
            while True:
                await asyncio.sleep(beat / 2)
                send("HEARTBEAT")
                for name, channel in channels.items():
                    resend(name, channel.tick(time.monotonic()))
                await writer.drain()

        tasks = [asyncio.create_task(receive()), asyncio.create_task(keep_alive()), failed]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in tasks:
                task.cancel()
    finally:
        writer.close()
