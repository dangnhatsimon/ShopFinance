"""
Launch DuckDB's built-in Web UI against `warehouse/jaffle_shop.duckdb`.

Local usage:
    python scripts/start_duckdb_ui.py
    -> Open http://localhost:4213

Docker usage (via docker-compose.yml):
    Runs DuckDB UI on internal loopback port 4213 and forwards TCP from
    0.0.0.0:4214 -> localhost:4213. Docker maps host 127.0.0.1:4213 -> container 4214,
    so the host browser connects to http://localhost:4213 with matching Host/Origin headers.
"""

from __future__ import annotations

import argparse
import asyncio
import signal
import sys
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB_PATH = REPO_ROOT / "warehouse" / "jaffle_shop.duckdb"


async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def run_tcp_forwarder(listen_host: str, listen_port: int, target_port: int) -> None:
    async def handle_client(
        client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(
                "localhost", target_port
            )
        except OSError:
            client_writer.close()
            return

        await asyncio.gather(
            _pipe(client_reader, upstream_writer),
            _pipe(upstream_reader, client_writer),
            return_exceptions=True,
        )

    server = await asyncio.start_server(handle_client, listen_host, listen_port)
    async with server:
        await server.serve_forever()


async def serve_forever(
    db_path: Path,
    ui_port: int,
    listen_host: str | None,
    listen_port: int | None,
    read_write: bool,
) -> None:
    if not db_path.exists():
        print(
            f"DuckDB database not found at {db_path}.\n"
            "Run the pipeline first:\n"
            "  docker compose run --rm dbt\n"
            "  (or locally: python scripts/run_pipeline.py)",
            file=sys.stderr,
        )
        sys.exit(1)

    if read_write:
        con = duckdb.connect(str(db_path))
    else:
        # DuckDB's UI extension lazily attaches a writable `_duckdb_ui` state catalog on
        # first browser load, which fails if the primary connection is opened read_only=True.
        # Opening an in-memory primary session and attaching the warehouse file READ_ONLY
        # keeps the warehouse safe/unlocked while allowing `_duckdb_ui` to initialize cleanly.
        con = duckdb.connect(":memory:")
        escaped_path = str(db_path.resolve()).replace("\\", "/").replace("'", "''")
        con.execute(f"ATTACH '{escaped_path}' AS jaffle_shop (READ_ONLY);")
        con.execute("USE jaffle_shop;")
    try:
        con.execute("INSTALL ui; LOAD ui;")
        con.execute(f"SET ui_local_port = {ui_port};")
        con.execute("CALL start_ui_server();")

        mode = "read-write" if read_write else "read-only"
        print(f"DuckDB UI started ({mode}) for: {db_path}", flush=True)
        print(f"Open in your browser: http://localhost:{ui_port}", flush=True)

        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass  # Windows event loop

        if listen_host and listen_port:
            print(f"Forwarding {listen_host}:{listen_port} -> localhost:{ui_port}", flush=True)
            proxy_task = asyncio.create_task(
                run_tcp_forwarder(listen_host, listen_port, ui_port)
            )
            try:
                await stop_event.wait()
            except KeyboardInterrupt:
                pass
            finally:
                proxy_task.cancel()
        else:
            try:
                await stop_event.wait()
            except KeyboardInterrupt:
                pass
    finally:
        try:
            con.execute("CALL stop_ui_server();")
        except Exception:
            pass
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Start DuckDB Web UI server.")
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH)
    parser.add_argument("--ui-port", type=int, default=4213, help="DuckDB UI port (default: 4213)")
    parser.add_argument(
        "--listen-host",
        type=str,
        default=None,
        help="Optional TCP forwarder bind host (e.g., 0.0.0.0 inside Docker)",
    )
    parser.add_argument(
        "--listen-port",
        type=int,
        default=None,
        help="Optional TCP forwarder bind port (e.g., 4214 inside Docker)",
    )
    parser.add_argument(
        "--read-write",
        action="store_true",
        help="Open DuckDB in read-write mode (default is read-only to avoid locking dbt).",
    )
    args = parser.parse_args()
    try:
        asyncio.run(
            serve_forever(
                db_path=args.db_path,
                ui_port=args.ui_port,
                listen_host=args.listen_host,
                listen_port=args.listen_port,
                read_write=args.read_write,
            )
        )
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
