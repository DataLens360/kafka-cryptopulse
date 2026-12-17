"""Check that .env.example matches docker-compose.yml and that no secrets or stale settings are committed."""
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
REQUIRED_KEYS = ["KAFKA_BOOTSTRAP_SERVERS", "POSTGRES_HOST", "POSTGRES_PORT",
                 "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"]
PLACEHOLDER_PASSWORDS = {"change_me", "changeme", "your_password_here"}
STALE_PATTERNS = [(re.compile(r"redpanda", re.I), "mentions Redpanda"),
                  (re.compile(r"localhost:5432|POSTGRES_PORT\s*=\s*5432"), "uses host port 5432")]
THIS_FILE = Path(__file__).name

results = []  # (check, ok, detail)


def record(check: str, ok: bool, detail: str) -> None:
    results.append((check, ok, detail))


def parse_env(path: Path) -> dict:
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip()
    return values


def host_ports(service: dict) -> list:
    ports = []
    for mapping in service.get("ports", []):
        parts = str(mapping).split(":")
        if len(parts) >= 2:
            ports.append(int(parts[-2]))
    return ports


def compose_default(value: str, var: str):
    match = re.search(r"\$\{" + var + r":-([^}]*)\}", str(value))
    return match.group(1) if match else None


def git_files() -> list:
    try:
        out = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True)
        return out.stdout.splitlines()
    except (OSError, subprocess.CalledProcessError):
        return []


def main() -> int:
    env = parse_env(ROOT / ".env.example")
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]

    missing = [k for k in REQUIRED_KEYS if k not in env]
    record(".env.example has required keys", not missing, f"missing {missing}" if missing else "all present")

    kafka_ports = sorted(p for name, svc in services.items() if name.startswith("kafka-") and name != "kafka-ui"
                         for p in host_ports(svc))
    example_ports = sorted(int(addr.rsplit(":", 1)[1]) for addr in env.get("KAFKA_BOOTSTRAP_SERVERS", "").split(",") if ":" in addr)
    record("Kafka ports match compose", kafka_ports == example_ports,
           f"compose {kafka_ports}, .env.example {example_ports}")

    pg = services.get("postgres", {})
    pg_ports = host_ports(pg)
    record("Postgres port matches compose", [int(env.get("POSTGRES_PORT", 0))] == pg_ports,
           f"compose {pg_ports}, .env.example {env.get('POSTGRES_PORT')}")

    pg_env = pg.get("environment", {})
    for var in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD"):
        default = compose_default(pg_env.get(var, ""), var)
        record(f"{var} default matches compose", default == env.get(var), f"compose {default!r}, .env.example {env.get(var)!r}")

    record("example password is a placeholder", env.get("POSTGRES_PASSWORD") in PLACEHOLDER_PASSWORDS,
           f"value {env.get('POSTGRES_PASSWORD')!r}")

    tracked = git_files()
    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines() if (ROOT / ".gitignore").exists() else []
    record(".env is git-ignored", ".env" in [g.strip() for g in gitignore], "listed in .gitignore")
    record(".env is not tracked", ".env" not in tracked, "not in git ls-files" if ".env" not in tracked else "TRACKED, remove it")

    problems = []
    for name in tracked:
        path = ROOT / name
        if path.suffix not in {".py", ".md", ".yml", ".yaml", ".sql", ".txt", ".example", ""} and path.name != ".env.example":
            continue
        if path.name == THIS_FILE or not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for pattern, label in STALE_PATTERNS:
            if pattern.search(text):
                problems.append(f"{name} {label}")
    record("no stale Redpanda / port 5432 references", not problems, f"{problems}" if problems else f"{len(tracked)} tracked files scanned")

    failures = 0
    for check, ok, detail in results:
        failures += 0 if ok else 1
        print(f"[{'PASS' if ok else 'FAIL'}] {check:<42} {detail}")
    print(f"\nChecks failed: {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())