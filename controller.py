"""Local page and process control. Market data and orders run in live.py."""

import http.client
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = Path(os.environ.get("PAPER_DATA_DIR", ROOT)).resolve()


class TradingProcess:
    def __init__(self):
        self.lock = threading.Lock()
        self.process = None
        self.port = None

    def start(self, resume=False):
        with self.lock:
            if self.process is not None and self.process.poll() is None:
                return False
            args = [sys.executable, str(ROOT / "live.py"), "--worker"]
            if resume:
                args.append("--resume")
            process = subprocess.Popen(
                args, cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                text=True, encoding="utf-8", errors="replace",
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            self.process, self.port = process, None
            threading.Thread(target=self.read_worker, args=(process,), daemon=True).start()
            return True

    def read_worker(self, process):
        with process.stdout as output:
            port = output.readline().strip()
            if port.isdecimal():
                with self.lock:
                    if self.process is process:
                        self.port = int(port)
            for line in output:
                if sys.stderr is not None:
                    sys.stderr.write(line)
        if process.wait() and os.environ.get("PAPER_RESTART_FAILED") == "1":
            with self.lock:
                if self.process is process:
                    # Let the service manager restart both processes after an unexpected worker exit.
                    os._exit(1)

    def connection(self):
        with self.lock:
            if self.process is None or self.process.poll() is not None:
                status = "failed" if self.process and self.process.returncode else "stopped"
                return None, status
            return self.port, "starting"


def was_stopped():
    journal = DATA / "paper.sqlite"
    if not journal.is_file():
        return False
    with sqlite3.connect(journal.as_uri() + "?mode=ro", uri=True) as db:
        row = db.execute("select payload from journal where id=1").fetchone()
    return bool(row and json.loads(row[0]).get("trade_stopped"))


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, body, status=200, content_type="application/json; charset=utf-8"):
        if not isinstance(body, bytes):
            body = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass

    def forward(self, port, body=None):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=9)
        try:
            connection.request(self.command, self.path, body, {
                "Origin": f"http://127.0.0.1:{port}", "X-Paper": "1", "Content-Type": "application/json",
            })
            response = connection.getresponse()
            return response.read(), response.status
        finally:
            connection.close()

    def do_GET(self):
        if self.path in ("/", "/auto", "/manual"):
            self.send((ROOT / "panel.html").read_bytes(), content_type="text/html; charset=utf-8")
            return
        if self.path != "/state" and self.path.partition("?")[0] != "/account":
            self.send({}, 404)
            return
        port, status = self.server.worker.connection()
        if port is not None:
            try:
                self.send(*self.forward(port))
                return
            except (OSError, http.client.HTTPException):
                _, status = self.server.worker.connection()
        if self.path != "/state":
            self.send({"message": "交易程序暂未就绪，请稍后重试"}, 503)
            return
        self.send({"lifecycle": status, "now": time.time()})

    def do_POST(self):
        if self.headers.get("Origin") != f"http://127.0.0.1:{self.server.server_port}" or self.headers.get("X-Paper") != "1":
            self.send({}, 403)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= 4096:
                raise ValueError
            body = self.rfile.read(length)
            if self.path == "/auto-run":
                command = json.loads(body)
                if not isinstance(command, dict) or type(command.get("running")) is not bool:
                    raise ValueError
                if command["running"]:
                    started = self.server.worker.start(resume=True)
                    self.send({"message": "正在启动交易程序" if started else "交易程序仍在运行或收尾"}, 200 if started else 409)
                    return
            port, status = self.server.worker.connection()
            if port is None:
                message = "交易程序正在启动" if status == "starting" else "交易程序已停止，请先启动"
                self.send({"message": message}, 409)
                return
            self.send(*self.forward(port, body))
        except ValueError:
            self.send({"message": "控制请求无效"}, 400)
        except (OSError, http.client.HTTPException):
            self.send({"message": "暂时无法连接交易程序，请查看运行状态"}, 502)


def serve(port=8765, ready=None):
    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        server.worker = TradingProcess()
        if not was_stopped():
            server.worker.start()
        if ready:
            ready()
        server.serve_forever()


if __name__ == "__main__":
    serve(int(os.environ.get("PAPER_PORT", "8765")))
