"""Create a local virtual environment, check it and serve the paper dashboard."""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import threading
import venv
import webbrowser

ROOT = Path(__file__).resolve().parent
ENV = ROOT / ".venv"
PYTHON = ENV / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
DEPS = ROOT / "requirements.txt"


def prepare():
    if sys.version_info < (3, 11):
        raise SystemExit("请使用 Python 3.11 或更新版本。")
    if not PYTHON.is_file():
        print("正在创建本项目专用的 Python 环境…", flush=True)
        venv.create(ENV, with_pip=True)
    stamp = ENV / ".installed"
    digest = hashlib.sha256(DEPS.read_bytes()).hexdigest()
    if not stamp.exists() or stamp.read_text() != digest:
        print("正在安装依赖，首次启动需要联网…", flush=True)
        subprocess.run([PYTHON, "-m", "pip", "install", "-r", DEPS], check=True)
        stamp.write_text(digest)
    if Path(sys.prefix).resolve() != ENV.resolve():
        raise SystemExit(subprocess.call([PYTHON, ROOT / "start.py", *sys.argv[1:]]))


def run():
    parser = argparse.ArgumentParser(description="BTC 五分钟预测盘 · 虚拟账户")
    parser.add_argument("--check", action="store_true", help="安装依赖并运行测试后退出")
    parser.add_argument("--no-browser", action="store_true", help="不自动打开浏览器")
    args = parser.parse_args()
    os.chdir(ROOT)
    prepare()
    if args.check:
        raise SystemExit(subprocess.call([sys.executable, "-m", "unittest", "discover", "-v"]))
    import controller
    import feed  # Check the worker's dependencies before serving the panel.

    port = int(os.getenv("PAPER_PORT", "8765"))
    if not 1 <= port <= 65535:
        raise SystemExit("PAPER_PORT 必须是 1 到 65535 之间的端口号。")
    controller.DATA.mkdir(parents=True, exist_ok=True)

    def ready():
        url = f"http://127.0.0.1:{port}/"
        print(f"预测盘已启动  {url}\n保持此窗口开启，按 Ctrl+C 退出。", flush=True)
        if not args.no_browser:
            threading.Thread(target=webbrowser.open, args=(url,), daemon=True).start()

    try:
        controller.serve(port, ready)
    except OSError as exc:
        raise SystemExit(f"无法启动，请检查端口 {port} 是否已被占用。{exc}") from None


if __name__ == "__main__":
    try:
        run()
    except KeyboardInterrupt:
        print("\n已退出。")
    except subprocess.CalledProcessError as exc:
        raise SystemExit(exc.returncode) from None
