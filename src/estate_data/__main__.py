"""CLI: bridge a Supabase table (data-scraper-agent silo) onto the signal plane.

Usage:
    python -m estate_data --source jobs --table jobs --spool out/jobs.jsonl

Config from env (estate-keys pattern: key files, never inline in units):
    SUPABASE_URL                project base URL
    SUPABASE_SERVICE_ROLE_KEY   or SUPABASE_KEY / SUPABASE_ANON_KEY
    EVENTBUSD_URL, EVENTBUS_TOKEN_FILE / EVENTBUS_TOKEN
"""

from __future__ import annotations

import argparse
import os
import sys

from . import bridge_supabase


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        prog="estate_data",
        description=(
            "Pull a Supabase table into a spool + manifest and publish "
            "data.<source>.batch"
        ),
    )
    ap.add_argument("--supabase-url", default=os.environ.get("SUPABASE_URL"))
    ap.add_argument("--table", default=os.environ.get("SUPABASE_TABLE"))
    ap.add_argument(
        "--api-key",
        default=(
            os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
            or os.environ.get("SUPABASE_KEY")
            or os.environ.get("SUPABASE_ANON_KEY")
        ),
    )
    ap.add_argument("--source", required=True, help="SIG-4 source segment")
    ap.add_argument("--spool", required=True, help="JSONL spool path for this batch")
    ap.add_argument("--select", default="*")
    ap.add_argument("--page-size", type=int, default=1000)
    ap.add_argument("--order", default=None)
    ap.add_argument("--notes", default="")
    ap.add_argument("--no-notify", action="store_true")
    args = ap.parse_args(argv)
    missing = [
        name
        for name, value in (
            ("SUPABASE_URL", args.supabase_url),
            ("SUPABASE_TABLE", args.table),
            ("SUPABASE_SERVICE_ROLE_KEY", args.api_key),
        )
        if not value
    ]
    if missing:
        print(f"estate_data: missing {', '.join(missing)}", file=sys.stderr)
        return 2
    mpath = bridge_supabase(
        args.supabase_url,
        args.table,
        args.api_key,
        args.spool,
        source=args.source,
        notes=args.notes,
        select=args.select,
        page_size=args.page_size,
        order=args.order,
        notify=not args.no_notify,
    )
    if mpath is None:
        print(
            f"estate_data: {args.table}: empty table; no batch emitted",
            file=sys.stderr,
        )
        return 0
    print(mpath)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
