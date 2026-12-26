"""Capture the local dashboards with headless Edge, as dated execution evidence.

python scripts/capture_interfaces.py evidence/<folder>
Superset asks for a login: the script reads it from monitoring/superset/.env and never prints it.
"""
import argparse
import asyncio
import base64
import json
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

import websockets

ROOT = Path(__file__).resolve().parents[1]
EDGE = Path(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe")
SUPERSET = "http://127.0.0.1:8088"
PAGES = {
    "grafana-marche": ("http://127.0.0.1:3000/d/binance-market?kiosk&from=now-1h&to=now", 1350),
    "grafana-technique": ("http://127.0.0.1:3000/d/binance-health?kiosk&from=now-1h&to=now", 1500),
    "grafana-modeles": ("http://127.0.0.1:3000/d/binance-models?kiosk&from=now-3h&to=now", 1550),
    "spark-streaming": ("http://127.0.0.1:4042/StreamingQuery/", 700),
    "prometheus-cibles": ("http://127.0.0.1:9090/targets", 600),
    "superset-marche": (f"{SUPERSET}/superset/dashboard/1/?standalone=1", 2300),
}


async def capture(port, names, output, wait):
    for _ in range(60):
        try:
            targets = json.load(urllib.request.urlopen(f"http://127.0.0.1:{port}/json", timeout=2))
            target = next(t for t in targets if t["type"] == "page")
            break
        except (OSError, StopIteration):
            await asyncio.sleep(0.5)
    async with websockets.connect(target["webSocketDebuggerUrl"], max_size=None) as socket:
        number = 0

        async def call(method, **params):
            nonlocal number
            number += 1
            await socket.send(json.dumps({"id": number, "method": method, "params": params}))
            while True:
                reply = json.loads(await socket.recv())
                if reply.get("id") == number:
                    if "error" in reply:
                        raise RuntimeError(f"{method}: {reply['error']['message']}")
                    return reply["result"]

        await call("Page.enable")
        if any(name.startswith("superset") for name in names):
            env = dict(line.split("=", 1) for line in
                       (ROOT / "monitoring/superset/.env").read_text().splitlines() if "=" in line)
            await call("Page.navigate", url=f"{SUPERSET}/login/")
            await asyncio.sleep(8)
            await call("Runtime.evaluate", expression=(
                "document.querySelector('[name=username]').value='admin';"
                f"document.querySelector('[name=password]').value={json.dumps(env['SUPERSET_ADMIN_PASSWORD'])};"
                "document.querySelector('form[name=login], form').submit()"))
            await asyncio.sleep(8)
        for name in names:
            url, height = PAGES[name]
            await call("Emulation.setDeviceMetricsOverride", width=1600, height=height, deviceScaleFactor=1, mobile=False)
            await call("Page.navigate", url=url)
            await asyncio.sleep(wait)
            image = await call("Page.captureScreenshot", format="png")
            (output / f"{name}.png").write_bytes(base64.b64decode(image["data"]))
            print("CAPTURED", name, time.strftime("%H:%M:%S", time.gmtime()), "UTC", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("output", type=Path)
    parser.add_argument("--only", nargs="+", choices=PAGES, default=list(PAGES))
    parser.add_argument("--wait", type=float, default=12, help="seconds given to each page to draw")
    parser.add_argument("--port", type=int, default=9333)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as profile:
        browser = subprocess.Popen([EDGE, "--headless=new", f"--remote-debugging-port={args.port}", "--no-first-run",
                                    f"--user-data-dir={profile}", "--disable-extensions", "about:blank"],
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            asyncio.run(capture(args.port, args.only, args.output, args.wait))
        finally:
            browser.terminate()
            browser.wait(20)


if __name__ == "__main__":
    main()
