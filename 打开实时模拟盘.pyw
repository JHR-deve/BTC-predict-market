import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import webbrowser
from pathlib import Path
from tkinter import messagebox

root = Path(__file__).resolve().parent
url = "http://127.0.0.1:8765"

def ready():
    try:
        with urllib.request.urlopen(url+"/state",timeout=1) as response:
            return b'"lifecycle"' in response.read()
    except OSError:
        return False

if not ready():
    with (root/"live.err").open("a",encoding="utf-8") as log:
        subprocess.Popen([sys.executable,str(root/"controller.py")],cwd=root,
                         stdout=log,stderr=log,creationflags=subprocess.CREATE_NO_WINDOW)
    for _ in range(25):
        if ready():break
        time.sleep(.2)
if ready():
    webbrowser.open(url)
else:
    messagebox.showerror("实时模拟盘","本地服务未启动，请查看项目目录内的 live.err。")
