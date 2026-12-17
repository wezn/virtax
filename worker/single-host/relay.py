"""Forward the three pre-bound loopback sockets from inside the namespace."""

import asyncio
import socket
import sys


async def pipe(reader, writer):
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()
    writer.write_eof()


async def forward(reader, writer, target):
    other = None
    try:
        peer, other = await asyncio.wait_for(asyncio.open_connection(*target), 5)
        async with asyncio.TaskGroup() as jobs:
            jobs.create_task(pipe(reader, other))
            jobs.create_task(pipe(peer, writer))
    except* (OSError, TimeoutError, ConnectionError):
        pass
    finally:
        writer.close()
        if other:
            other.close()


async def main():
    servers = []
    for fd in sys.argv[1:]:
        sock = socket.socket(fileno=int(fd))
        port = sock.getsockname()[1]
        host = "127.0.0.1" if port == 7481 else "10.79.0.10"

        def handle(reader, writer, target=(host, port)):
            return forward(reader, writer, target)

        servers.append(await asyncio.start_server(handle, sock=sock))
    await asyncio.gather(*(server.serve_forever() for server in servers))


if __name__ == "__main__":
    asyncio.run(main())
