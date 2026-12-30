"""Start the WHOLE pipeline with one command and stop it all with Ctrl+C.

    python scripts/run_pipeline.py                # producer + metrics + alerts + 3 sinks + API
    python scripts/run_pipeline.py --no-producer  # everything except the Binance producer
    python scripts/run_pipeline.py --seconds 120

Needs: docker compose up -d (Kafka + Postgres), topics created, .env present.
Dashboard: http://127.0.0.1:8000
"""
import argparse
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
SERVICES = [
    ("api", ["scripts/run_api.py"]),
    ("sink-trades", ["scripts/run_sink.py", "trades"]),
    ("sink-metrics", ["scripts/run_sink.py", "metrics"]),
    ("sink-alerts", ["scripts/run_sink.py", "alerts"]),
    ("metrics", ["scripts/run_metrics.py"]),
    ("alerts", ["scripts/run_alerts.py"]),
    ("producer", ["scripts/run_producer.py", "--seconds", "0"]),
]


def pump(name, proc):
    for line in proc.stdout:
        print(f"[{name:<12}] {line.rstrip()}", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-producer", action="store_true")
    ap.add_argument("--seconds", type=int, default=0, help="stop everything after N seconds")
    args = ap.parse_args()

    procs = []
    try:
        for name, cmd in SERVICES:
            if name == "producer" and args.no_producer:
                continue
            p = subprocess.Popen([PY, "-u", *cmd], cwd=ROOT, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True)
            procs.append((name, p))
            threading.Thread(target=pump, args=(name, p), daemon=True).start()
            print(f"started {name} (pid {p.pid})", flush=True)
            time.sleep(1.0)
        print("\nAll services started. Dashboard: http://127.0.0.1:8000   (Ctrl+C to stop everything)\n", flush=True)
        deadline = time.monotonic() + args.seconds if args.seconds else None
        while deadline is None or time.monotonic() < deadline:
            dead = [n for n, p in procs if p.poll() is not None]
            if dead:
                print(f"\nservice(s) exited: {', '.join(dead)}. Stopping the rest.", flush=True)
                break
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nCtrl+C: stopping all services...", flush=True)
    finally:
        for _, p in procs:                  # only the processes THIS script started
            if p.poll() is None:
                p.terminate()
        end = time.monotonic() + 20
        for name, p in procs:
            try:
                p.wait(timeout=max(0.1, end - time.monotonic()))
            except subprocess.TimeoutExpired:
                print(f"{name} did not stop in time, killing it", flush=True)
                p.kill()
    return 0


if __name__ == "__main__":
    sys.exit(main())
