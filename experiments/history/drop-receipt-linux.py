"""Withhold one successful database response on isolated loopback connections."""
import asyncio
from contextlib import suppress
import json
import sys

BACKENDS = {"clickhouse": 58123, "timescale": 55430, "quest": 59000}


async def upstream_request(client, backend):
    while chunk := await client.read(65536):
        backend.write(chunk)
        await backend.drain()


async def intercept_receipt(engine, backend, client):
    if engine == "timescale":
        while True:
            header = await backend.readexactly(5)
            size = int.from_bytes(header[1:], "big")
            if not 4 <= size <= 65536:
                raise ValueError("unexpected PostgreSQL response frame size")
            message = await backend.readexactly(size - 4)
            if header[:1] == b"C" and message == b"COMMIT\x00":
                return "PostgreSQL CommandComplete COMMIT"
            client.write(header + message)
            await client.drain()

    while True:
        headers = await backend.readuntil(b"\r\n\r\n")
        status = headers.split(b" ", 2)[1]
        if status == (b"200" if engine == "clickhouse" else b"204"):
            return f"HTTP {status.decode('ascii')}"
        if not status.startswith(b"1"):
            raise ValueError(f"backend returned HTTP {status.decode('ascii')}")
        client.write(headers)
        await client.drain()


async def run(engine, binary, start):
    observed = asyncio.get_running_loop().create_future()

    async def proxy(reader, client):
        server.close()
        backend_writer = None
        forwarding = None
        try:
            backend_reader, backend_writer = await asyncio.open_connection("127.0.0.1", BACKENDS[engine])
            forwarding = asyncio.create_task(upstream_request(reader, backend_writer))
            response = await intercept_receipt(engine, backend_reader, client)
            client.transport.abort()
            observed.set_result(response)
        except Exception as exc:
            if not observed.done():
                observed.set_exception(exc)
        finally:
            client.close()
            if backend_writer is not None:
                backend_writer.close()
            if forwarding is not None:
                forwarding.cancel()
                with suppress(asyncio.CancelledError, ConnectionError):
                    await forwarding

    server = await asyncio.start_server(proxy, "127.0.0.1", 0)
    async with server:
        port = server.sockets[0].getsockname()[1]
        child = await asyncio.create_subprocess_exec(
            binary, "discard-receipt", engine, "--start", start, "--via-port", str(port),
        )
        try:
            receipt, exit_code = await asyncio.wait_for(asyncio.gather(observed, child.wait()), 35)
            if exit_code != 75:
                raise RuntimeError(f"client did not report receipt loss (exit {exit_code})")
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()
    print(json.dumps({"stage": "wire_receipt_loss", "backend_receipt": receipt,
                      "client_exit_code": exit_code, "rows_sent": 100, "first_index": int(start)}))


if __name__ == "__main__":
    asyncio.run(run(*sys.argv[1:]))
