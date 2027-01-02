"""Contract tests for the Supabase silo bridge (data-scraper-agent output)."""

from __future__ import annotations

import http.server
import json
import sys
import tempfile
import threading
import unittest
import urllib.parse
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import estate_data as ed  # noqa: E402

ROWS = [
    {"id": 1, "name": "alpha", "url": "https://example.test/1", "score": 9},
    {"id": 2, "name": "beta", "url": "https://example.test/2", "score": 7},
    {"id": 3, "name": "gamma", "url": "https://example.test/3", "score": 5},
    {"id": 4, "name": "delta", "url": "https://example.test/4", "score": 3},
    {"id": 5, "name": "epsilon", "url": "https://example.test/5", "score": 1},
]


class _Supabase(http.server.BaseHTTPRequestHandler):
    rows: list[dict[str, Any]] = ROWS
    fail_after: int | None = None
    calls: list[tuple[str, str | None]] = []

    def do_GET(self) -> None:  # noqa: N802
        _Supabase.calls.append((self.path, self.headers.get("apikey")))
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        limit = int(qs.get("limit", ["1000"])[0])
        offset = int(qs.get("offset", ["0"])[0])
        if _Supabase.fail_after is not None and offset >= _Supabase.fail_after:
            self.send_response(500)
            self.end_headers()
            self.wfile.write(b'{"message":"boom"}')
            return
        page = _Supabase.rows[offset : offset + limit]
        body = json.dumps(page).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: N802
        pass


class _Bus(http.server.BaseHTTPRequestHandler):
    seen: list[tuple[str, bytes, str | None]] = []

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", 0))
        _Bus.seen.append(
            (self.path, self.rfile.read(length), self.headers.get("Authorization"))
        )
        self.send_response(200)
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:  # noqa: N802
        pass


class SupabaseBridgeTests(unittest.TestCase):
    def setUp(self) -> None:
        _Supabase.rows = list(ROWS)
        _Supabase.fail_after = None
        _Supabase.calls = []
        _Bus.seen = []
        self.supabase = http.server.HTTPServer(("127.0.0.1", 0), _Supabase)
        self.bus = http.server.HTTPServer(("127.0.0.1", 0), _Bus)
        self.supabase_port = self.supabase.server_address[1]
        self.bus_port = self.bus.server_address[1]
        threading.Thread(target=self.supabase.serve_forever, daemon=True).start()
        threading.Thread(target=self.bus.serve_forever, daemon=True).start()

    def tearDown(self) -> None:
        self.supabase.shutdown()
        self.bus.shutdown()

    def test_bridge_paginates_spools_manifests_and_publishes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool = Path(td) / "jobs.jsonl"
            mpath = ed.bridge_supabase(
                f"http://127.0.0.1:{self.supabase_port}",
                "jobs",
                "sekrit-key",
                spool,
                source="jobs",
                page_size=2,
                order="id.asc",
                notes="data-scraper-agent bridge",
                eventbus_url=f"http://127.0.0.1:{self.bus_port}",
            )
            self.assertEqual(mpath, str(spool) + ".manifest.json")
            rows = list(ed.read_jsonl(spool))
            self.assertEqual([r["id"] for r in rows], [1, 2, 3, 4, 5])
            self.assertTrue(ed.verify_manifest(spool))
            env = json.loads(Path(mpath).read_text())
            self.assertEqual(env["fmt"], "estate.data")
            self.assertEqual(env["kind"], "jobs.raw.manifest")
            self.assertEqual(env["data"]["records"], 5)
            self.assertEqual(env["data"]["producer"], "jobs")
            self.assertEqual(env["data"]["sha256"], ed.sha256_file(spool))
            self.assertEqual(env["data"]["notes"], "data-scraper-agent bridge")
        # pagination: 3 requests (2, 2, 1) with limit/offset and the api key
        self.assertEqual(len(_Supabase.calls), 3)
        self.assertEqual(_Supabase.calls[0][1], "sekrit-key")
        self.assertIn("offset=2", _Supabase.calls[1][0])
        self.assertIn("order=id.asc", _Supabase.calls[0][0])
        # one best-effort batch event carrying the manifest envelope (SIG-4)
        self.assertEqual(len(_Bus.seen), 1)
        path, body, auth = _Bus.seen[0]
        self.assertEqual(path, "/publish/data.jobs.batch")
        self.assertIsNone(auth)  # no token configured in this test
        self.assertEqual(json.loads(body)["data"]["records"], 5)

    def test_empty_table_emits_nothing(self) -> None:
        _Supabase.rows = []
        with tempfile.TemporaryDirectory() as td:
            spool = Path(td) / "empty.jsonl"
            mpath = ed.bridge_supabase(
                f"http://127.0.0.1:{self.supabase_port}",
                "jobs",
                "k",
                spool,
                source="jobs",
                eventbus_url=f"http://127.0.0.1:{self.bus_port}",
            )
            self.assertIsNone(mpath)
            self.assertFalse((Path(td) / "empty.jsonl.manifest.json").exists())
        self.assertEqual(_Bus.seen, [])

    def test_partial_pull_raises_and_leaves_no_manifest(self) -> None:
        _Supabase.fail_after = 2
        with tempfile.TemporaryDirectory() as td:
            spool = Path(td) / "partial.jsonl"
            with self.assertRaises(RuntimeError):
                ed.bridge_supabase(
                    f"http://127.0.0.1:{self.supabase_port}",
                    "jobs",
                    "k",
                    spool,
                    source="jobs",
                    page_size=2,
                    eventbus_url=f"http://127.0.0.1:{self.bus_port}",
                )
            # crashed run leaves no adoptable output (SIG-2)
            self.assertFalse((Path(td) / "partial.jsonl.manifest.json").exists())
        self.assertEqual(_Bus.seen, [])

    def test_tampered_spool_is_refused(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool = Path(td) / "jobs.jsonl"
            ed.bridge_supabase(
                f"http://127.0.0.1:{self.supabase_port}",
                "jobs",
                "k",
                spool,
                source="jobs",
                notify=False,
            )
            self.assertTrue(ed.verify_manifest(spool))
            with open(spool, "a", encoding="utf-8") as f:
                f.write('{"id": 6, "name": "tampered"}\n')
            self.assertFalse(ed.verify_manifest(spool))


if __name__ == "__main__":
    unittest.main()
