"""Create .env from .env.example with fresh random secrets (Python standard library only).

Every <placeholder> in .env.example is replaced with a random value, so a new computer
can start the stack without inventing passwords by hand. An existing .env is never
overwritten (it holds the passwords your databases were created with).

    python scripts/generate_env.py
"""
from __future__ import annotations

import argparse
import base64
import os
import re
import secrets
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PLACEHOLDER = re.compile(r"^([A-Z0-9_]+)=<[^>]*>\s*$")


def secret_for(name: str) -> str:
    if name == "AIRFLOW_FERNET_KEY":  # Airflow needs a 32-byte url-safe base64 key
        return base64.urlsafe_b64encode(os.urandom(32)).decode()
    if name == "METABASE_ADMIN_PASSWORD":  # Metabase wants letters and digits
        return "Iip-" + secrets.token_urlsafe(14) + "9"
    return secrets.token_urlsafe(24)


def build(example_text: str) -> str:
    lines = []
    for line in example_text.splitlines():
        match = PLACEHOLDER.match(line)
        if match:
            line = f"{match.group(1)}={secret_for(match.group(1))}"
        elif line.startswith("AIRFLOW_UID=") and hasattr(os, "getuid") and sys.platform.startswith("linux"):
            line = f"AIRFLOW_UID={os.getuid()}"  # Linux: files written by Airflow belong to you
        lines.append(line)
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", default=str(ROOT / ".env"), help="where to write (default: .env)")
    args = parser.parse_args()
    out = Path(args.output)
    if out.exists():
        raise SystemExit(f"{out} already exists - keeping it (delete it first only if you also reset "
                         "the Docker volumes: docker compose down -v)")
    text = build((ROOT / ".env.example").read_text(encoding="utf-8"))
    left = [l for l in text.splitlines() if "=<" in l]
    if left:
        raise SystemExit(f"Unfilled placeholders: {left}")
    out.write_text(text, encoding="utf-8")
    print(f"Created {out} with random passwords. Open it to see your logins (it is never uploaded to GitHub).")


if __name__ == "__main__":
    main()
