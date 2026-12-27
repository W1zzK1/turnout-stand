#!/usr/bin/env python3
"""Serve the turnout simulator and receive telemetry from a USB controller."""

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
from pathlib import Path
import sqlite3
import threading
import time
from urllib.parse import urlsplit
from uuid import uuid4


ROOT = Path(__file__).resolve().parent
BAUD_RATE = 115200
HEARTBEAT_TIMEOUT = 2.5
CONFIRMATION_TIMEOUT = 3.0
ROUTES = ("straight", "diverging")
SCENARIOS = ("normal", "missing")
WORKSPACE_ID = "vsm-stand"
PROPERTY = {
    "entityId": "turnout-01",
    "componentName": "telemetry",
    "propertyName": "switchState",
}


def iso_time(value=None):
    value = value or datetime.now(timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_time(value):
    if not isinstance(value, str):
        raise ValueError("Укажи дату и время в формате ISO 8601 с часовым поясом.")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.utcoffset() is None or parsed.microsecond % 1000:
            raise ValueError
    except (ValueError, OverflowError) as error:
        raise ValueError("Укажи дату и время в ISO 8601 с часовым поясом и точностью до миллисекунд.") from error
    return parsed.astimezone(timezone.utc)


@dataclass
class Command:
    id: str
    route: str
    scenario: str
    started: float
    sent: bool = False
    moving: bool = False


class Bench:
    def __init__(self, db_path):
        self.lock = threading.Lock()
        self.db = sqlite3.connect(db_path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        with self.db:
            self.db.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY,
                    time TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    route TEXT,
                    command_id TEXT,
                    elapsed_ms INTEGER,
                    value TEXT
                )
            """)
            self.db.execute("CREATE INDEX IF NOT EXISTS events_time ON events(time)")
        self.connected = False
        self.last_seen_at = None
        self.last_heartbeat = None
        self.current_value = None
        self.pending = None

    def close(self):
        with self.lock:
            self.db.close()

    def _record(self, kind, *, command=None, elapsed=None, value=None):
        with self.db:
            self.db.execute(
                "INSERT INTO events (time, kind, route, command_id, elapsed_ms, value) VALUES (?, ?, ?, ?, ?, ?)",
                (iso_time(), kind, command.route if command else None,
                 command.id if command else None, elapsed, value),
            )

    def _cancel_command(self):
        if self.pending:
            self._record("cancelled", command=self.pending)
            self.pending = None

    def _disconnect(self):
        if self.connected:
            self._record("disconnected")
            self._cancel_command()
        self.connected = False
        self.last_heartbeat = None
        self.current_value = None

    def link_lost(self):
        with self.lock:
            self._disconnect()

    def submit(self, route, scenario):
        with self.lock:
            if not self.connected:
                return HTTPStatus.SERVICE_UNAVAILABLE, {"error": "Контроллер не на связи."}
            if self.pending:
                return HTTPStatus.CONFLICT, {"error": "Предыдущая команда ещё выполняется."}
            self.pending = Command(uuid4().hex, route, scenario, time.monotonic())
            self._record("command", command=self.pending)
            return HTTPStatus.ACCEPTED, {"commandId": self.pending.id}

    def take_command(self):
        with self.lock:
            if not self.connected or not self.pending or self.pending.sent:
                return None
            command = self.pending
            command.sent = True
            return f"MOVE {command.id} {command.route} {command.scenario}\n".encode("ascii")

    def receive(self, message):
        fields = message.split()
        if not fields:
            return
        with self.lock:
            if fields in (["HELLO", "1"], ["HEARTBEAT", "1"]):
                self.last_heartbeat = time.monotonic()
                self.last_seen_at = iso_time()
                if not self.connected:
                    self.connected = True
                    self._record("connected")
                elif fields[0] == "HELLO":
                    self._record("restarted")
                    self._cancel_command()
                    self.current_value = None
                return

            command = self.pending
            if not self.connected or not command or not command.sent or len(fields) < 2 or fields[1] != command.id:
                return
            if fields == ["BUSY", command.id]:
                self._record("controller_busy", command=command)
                self.pending = None
                return
            if fields == ["MOVING", command.id, command.route] and not command.moving:
                command.moving = True
                self.current_value = f"moving_{command.route}"
                self._record("moving", command=command, value=self.current_value)
            elif fields == ["CONFIRMED", command.id, command.route] and command.moving:
                elapsed = round((time.monotonic() - command.started) * 1000)
                self.current_value = command.route
                self._record("confirmed", command=command, elapsed=elapsed, value=self.current_value)
                self.pending = None

    def tick(self):
        now = time.monotonic()
        with self.lock:
            if self.connected and now - self.last_heartbeat >= HEARTBEAT_TIMEOUT:
                self._disconnect()
                return
            command = self.pending
            if not command or now - command.started < CONFIRMATION_TIMEOUT:
                return
            elapsed = round((now - command.started) * 1000)
            self.current_value = f"unconfirmed_{command.route}"
            kind = "unconfirmed" if command.moving else "command_unacknowledged"
            self._record(kind, command=command, elapsed=elapsed, value=self.current_value)
            self.pending = None

    def snapshot(self):
        with self.lock:
            events = self.db.execute("SELECT * FROM events ORDER BY id DESC LIMIT 20")
            last_confirmed = self.db.execute(
                "SELECT route, time FROM events WHERE kind = 'confirmed' ORDER BY id DESC LIMIT 1"
            ).fetchone()
            return {
                "connected": self.connected,
                "lastSeen": self.last_seen_at,
                "currentValue": self.current_value,
                "pendingRoute": self.pending.route if self.pending else None,
                "lastConfirmed": dict(last_confirmed) if last_confirmed else None,
                "events": [dict(event) for event in events],
            }

    def read_history(self, request):
        lookup = (request.get("workspaceId"), request.get("entityId"),
                  request.get("componentName"), request.get("selectedProperties"))
        if lookup != (WORKSPACE_ID, PROPERTY["entityId"], PROPERTY["componentName"], [PROPERTY["propertyName"]]):
            raise ValueError("Укажи vsm-stand, turnout-01, telemetry и ['switchState'].")
        start = parse_time(request.get("startTime"))
        end = parse_time(request.get("endTime"))
        if start > end:
            raise ValueError("Начало интервала должно предшествовать концу.")
        limit = request.get("maxResults", 25)
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("maxResults должен быть целым числом от 1 до 200.")
        order = request.get("orderByTime", "ASCENDING")
        if order not in ("ASCENDING", "DESCENDING"):
            raise ValueError("orderByTime должен иметь значение ASCENDING или DESCENDING.")
        direction = "ASC" if order == "ASCENDING" else "DESC"
        with self.lock:
            rows = self.db.execute(
                f"SELECT time, value FROM events WHERE value IS NOT NULL AND time >= ? AND time <= ? "
                f"ORDER BY time {direction}, id {direction} LIMIT ?",
                (iso_time(start), iso_time(end), limit),
            )
            return {"propertyValues": [{
                "entityPropertyReference": PROPERTY,
                "values": [{"time": row["time"], "value": {"stringValue": row["value"]}} for row in rows],
            }]}


def serial_loop(bench, open_port, stop):
    while not stop.is_set():
        try:
            with open_port() as port:
                logging.info("Opened %s", port.name)
                buffer = bytearray()
                discard = False
                while not stop.is_set():
                    bench.tick()
                    message = bench.take_command()
                    if message and port.write(message) != len(message):
                        raise OSError("partial serial write")
                    chunk = port.read(min(port.in_waiting or 1, 512))
                    for byte in chunk:
                        if byte == 10:
                            if not discard:
                                bench.receive(buffer.decode("ascii", errors="replace").strip())
                            buffer.clear()
                            discard = False
                        elif not discard:
                            if len(buffer) == 192:
                                discard = True
                                buffer.clear()
                            else:
                                buffer.append(byte)
        except OSError as error:
            bench.link_lost()
            logging.debug("Serial port unavailable: %s", error)
            stop.wait(1.0)


def create_handler(bench, html):
    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, body, content_type="application/json; charset=utf-8"):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def json_reply(self, status, data):
            self.reply(status, json.dumps(data, ensure_ascii=False).encode("utf-8"))

        def do_GET(self):
            path = urlsplit(self.path).path
            if path in ("/", "/index.html"):
                self.reply(HTTPStatus.OK, html, "text/html; charset=utf-8")
            elif path == "/api/stand":
                self.json_reply(HTTPStatus.OK, bench.snapshot())
            elif path == "/favicon.ico":
                self.reply(HTTPStatus.NO_CONTENT, b"")
            else:
                self.json_reply(HTTPStatus.NOT_FOUND, {"error": "Запрошенный адрес не найден."})

        def do_POST(self):
            path = urlsplit(self.path).path
            if path not in ("/api/command", "/api/history"):
                return self.json_reply(HTTPStatus.NOT_FOUND, {"error": "Запрошенный адрес не найден."})
            if self.headers.get_content_type() != "application/json":
                return self.json_reply(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {"error": "Ожидается application/json."})
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 1 <= size <= 8192:
                    raise ValueError
                self.connection.settimeout(5)
                request = json.loads(self.rfile.read(size))
                if not isinstance(request, dict):
                    raise ValueError
            except (ValueError, TimeoutError):
                return self.json_reply(HTTPStatus.BAD_REQUEST, {"error": "Не удалось прочитать JSON-запрос."})

            if path == "/api/history":
                try:
                    result = bench.read_history(request)
                except (ValueError, OverflowError) as error:
                    return self.json_reply(HTTPStatus.BAD_REQUEST, {"error": str(error)})
                return self.json_reply(HTTPStatus.OK, result)

            route = request.get("route")
            scenario = request.get("scenario")
            if route not in ROUTES or scenario not in SCENARIOS:
                return self.json_reply(HTTPStatus.BAD_REQUEST, {"error": "Проверь маршрут и сценарий."})
            status, result = bench.submit(route, scenario)
            return self.json_reply(status, result)

        def log_message(self, format, *args):
            logging.debug(format, *args)

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serial", required=True, help="USB serial port, e.g. /dev/ttyUSB0 or /dev/serial/by-id/…")
    parser.add_argument("--host", default="127.0.0.1", help="Use 0.0.0.0 for a trusted local network")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--db", type=Path, default=ROOT / "turnout.sqlite3")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        import serial
    except ImportError:
        parser.exit(1, "Install pySerial on Raspberry Pi OS: sudo apt install python3-serial\n")

    def open_port():
        return serial.Serial(args.serial, BAUD_RATE, timeout=0.15, write_timeout=1)

    html = (ROOT / "index.html").read_bytes()
    bench = Bench(args.db)
    stop = threading.Event()
    try:
        with ThreadingHTTPServer((args.host, args.port), create_handler(bench, html)) as server:
            worker = threading.Thread(target=serial_loop, args=(bench, open_port, stop), daemon=True)
            worker.start()
            logging.info("Serving %s on port %d; device %s", args.host, server.server_port, args.serial)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                stop.set()
                worker.join()
    finally:
        bench.close()


if __name__ == "__main__":
    main()
