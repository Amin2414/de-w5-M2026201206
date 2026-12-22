"""Spark UI ekran görüntülərini Brave (headless + CDP) ilə çəkir.

    python scripts/capture_ui.py [--port 4040]

`python -m src.w5_pipeline --hold 600` ilə Spark UI açıq ikən işlədilir.
Spark REST API-dən app id və stage id-lərini tapır (job `description` sahəsinə görə),
sonra Brave-ı remote debugging portu ilə başladıb hər səhifəni CDP ilə PNG kimi saxlayır:
    screenshots/ui_01_jobs.png, ui_02_stages.png, ui_03_sql.png, ui_04_environment.png,
    ui_05_executors.png, ui_06_skew_stage.png, ui_07_salted_stage.png, ui_08_broadcast_stage.png
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import requests
import websocket

ROOT = Path(__file__).resolve().parents[1]
SHOTS = ROOT / "screenshots"
BRAVE = r"C:\Program Files\BraveSoftware\Brave-Browser\Application\brave.exe"
TMP = Path(os.environ.get("TEMP", r"C:\Users\Amin\AppData\Local\Temp")) / "opencode"
PROFILE = TMP / "brave-cdp-w5"
CDP_PORT = 9222
WIDTH = 1600


def api(base: str, path: str):
    r = requests.get(base + path, timeout=20)
    r.raise_for_status()
    return r.json()


def find_stage(base: str, app: str, job_part: str, prefer: str = "max_tasks") -> dict | None:
    jobs = api(base, f"/api/v1/applications/{app}/jobs")
    cand = [j for j in jobs if job_part.lower() in (j.get("description") or "").lower()
            and "warmup" not in (j.get("description") or "").lower()]
    if not cand:
        return None
    job = sorted(cand, key=lambda j: j.get("jobId", 0))[-1]
    stages = {s["stageId"]: s for s in api(base, f"/api/v1/applications/{app}/stages")}
    ids = [sid for sid in job.get("stageIds", []) if sid in stages]
    if not ids:
        return None
    if prefer == "max_tasks":
        max_tasks = max(stages[i].get("numTasks", 0) for i in ids)
        pool = [i for i in ids if stages[i].get("numTasks", 0) == max_tasks]
        sid = max(pool, key=lambda i: stages[i].get("executorRunTime", 0))
    else:
        sid = max(ids, key=lambda i: stages[i].get("executorRunTime", 0))
    st = stages[sid]
    return {
        "job_id": job["jobId"],
        "job_description": job.get("description"),
        "stage_id": sid,
        "num_tasks": st.get("numTasks"),
        "stage_ids": ids,
    }


def job_for_stage(base: str, app: str, stage_id: int) -> dict | None:
    """Verilmiş stage id-ni icra edən job-u tapır (ölçmələrdə qeyd olunan stage)."""
    jobs = api(base, f"/api/v1/applications/{app}/jobs")
    cand = [j for j in jobs if stage_id in j.get("stageIds", [])]
    if not cand:
        return None
    job = sorted(cand, key=lambda j: j.get("jobId", 0))[-1]
    stages = {s["stageId"]: s for s in api(base, f"/api/v1/applications/{app}/stages")}
    st = stages.get(stage_id, {})
    return {"job_id": job["jobId"], "job_description": job.get("description"), "stage_id": stage_id,
            "num_tasks": st.get("numTasks"), "stage_ids": job.get("stageIds", [])}


def cdp_http(path: str, method: str = "GET"):
    req = urllib.request.Request(f"http://127.0.0.1:{CDP_PORT}{path}", method=method)
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read().decode("utf-8"))


class Brave:
    def __init__(self) -> None:
        if PROFILE.exists():
            shutil.rmtree(PROFILE, ignore_errors=True)
        self.proc = subprocess.Popen(
            [BRAVE, "--headless=new", "--disable-gpu", "--no-first-run", "--hide-scrollbars",
             f"--remote-debugging-port={CDP_PORT}", f"--user-data-dir={PROFILE}",
             f"--window-size={WIDTH},1000", "about:blank"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        for _ in range(60):
            try:
                cdp_http("/json/version")
                return
            except Exception:
                time.sleep(0.5)
        raise RuntimeError("Brave CDP başlamadı")

    def close(self) -> None:
        try:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        except Exception:
            self.proc.kill()


def capture(url: str, out: Path, height: int = 1000, wait: float = 6.0) -> bool:
    out.parent.mkdir(parents=True, exist_ok=True)
    target = cdp_http("/json/new?" + urllib.parse.quote(url, safe=""), method="PUT")
    ws = websocket.create_connection(target["webSocketDebuggerUrl"], timeout=40)
    mid = 0

    def send(method: str, params: dict | None = None) -> dict:
        nonlocal mid
        mid += 1
        ws.send(json.dumps({"id": mid, "method": method, "params": params or {}}))
        while True:
            msg = json.loads(ws.recv())
            if msg.get("id") == mid:
                return msg

    try:
        send("Page.enable")
        send("Runtime.enable")
        send("Emulation.setDeviceMetricsOverride", {"width": WIDTH, "height": height, "deviceScaleFactor": 1, "mobile": False})
        time.sleep(wait)
        # JS/REST neticelerinin gelmesini gozle (body text > 200 simvol)
        for _ in range(30):
            res = send("Runtime.evaluate", {"expression": "document.body ? document.body.innerText.length : 0", "returnByValue": True})
            if res.get("result", {}).get("result", {}).get("value", 0) > 200:
                break
            time.sleep(0.5)
        time.sleep(1.5)
        shot = send("Page.captureScreenshot", {"format": "png", "captureBeyondViewport": False})
        data = shot.get("result", {}).get("data")
        if not data:
            return False
        out.write_bytes(base64.b64decode(data))
        return out.stat().st_size > 1000
    finally:
        ws.close()
        try:
            cdp_http(f"/json/close/{target['id']}")
        except Exception:
            pass


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=4040)
    ap.add_argument("--only", default="")
    args = ap.parse_args()
    base = f"http://localhost:{args.port}"
    app = api(base, "/api/v1/applications")[0]["id"]
    print("app:", app)

    # Skew və salted stage-ləri ölçmə fayllarındakı stage id-lərlə götürülür (dəqiq stage).
    skew = salted = None
    try:
        skew_id = json.loads((ROOT / "reports" / "skew_tasks.json").read_text(encoding="utf-8"))["stage_id"]
        skew = job_for_stage(base, app, skew_id)
    except Exception as exc:
        print("skew_tasks.json oxunmadı:", exc)
    if skew is None:
        skew = find_stage(base, app, "4b — skew")
    try:
        mm = json.loads((ROOT / "reports" / "measurements.json").read_text(encoding="utf-8"))
        salted = job_for_stage(base, app, mm["step4_skew"]["salted_skew_stage"]["stage_id"])
    except Exception as exc:
        print("measurements.json (salted) oxunmadı:", exc)
    if salted is None:
        salted = find_stage(base, app, "4c — salting")
    join = find_stage(base, app, "3a — broadcast")
    print("skew  :", json.dumps(skew, ensure_ascii=False))
    print("salted:", json.dumps(salted, ensure_ascii=False))
    print("join  :", json.dumps(join, ensure_ascii=False))
    (ROOT / "reports" / "ui_stages.json").write_text(json.dumps(
        {"app_id": app, "skew": skew, "salted": salted, "join": join}, ensure_ascii=False, indent=2), encoding="utf-8")

    pages = [
        ("ui_01_jobs", f"{base}/jobs/", 1000, 8.0),
        ("ui_02_stages", f"{base}/stages/", 1000, 8.0),
        ("ui_03_sql", f"{base}/SQL/", 1000, 8.0),
        ("ui_04_environment", f"{base}/environment/", 1000, 8.0),
        ("ui_05_executors", f"{base}/executors/", 1000, 8.0),
    ]
    if skew:
        pages.append(("ui_06_skew_stage", f"{base}/stages/stage/?id={skew['stage_id']}&attempt=0", 1500, 8.0))
    if salted:
        pages.append(("ui_07_salted_stage", f"{base}/stages/stage/?id={salted['stage_id']}&attempt=0", 1500, 8.0))
    if join:
        pages.append(("ui_08_broadcast_stage", f"{base}/stages/stage/?id={join['stage_id']}&attempt=0", 1100, 8.0))

    brave = Brave()
    try:
        for name, url, height, wait in pages:
            if args.only and args.only not in name:
                continue
            out = SHOTS / f"{name}.png"
            ok = capture(url, out, height, wait)
            print(f"  {'OK ' if ok else 'X  '} {name}: {out.stat().st_size if out.exists() else 0} B  <- {url}")
    finally:
        brave.close()


if __name__ == "__main__":
    main()
