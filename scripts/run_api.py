"""Start the API + dashboard:  python scripts/run_api.py   ->  http://127.0.0.1:8000"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import uvicorn  # noqa: E402

from cryptopulse import settings  # noqa: E402
from cryptopulse.logging_setup import setup_logging  # noqa: E402

if __name__ == "__main__":
    setup_logging()
    uvicorn.run("cryptopulse.api.app:create_app", factory=True, host=settings.api_host(),
                port=settings.api_port(), log_level="info")
