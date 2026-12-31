"""Contract tests for the canonical estate.data module (stdlib only)."""

from __future__ import annotations

import http.server
import json
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import estate_data as ed  # noqa: E402


class EnvelopeTests(unittest.TestCase):
    def test_envelope_shape(self) -> None:
        env = ed.envelope("x.state", {"a": 1})
        self.assertEqual(set(env.keys()), {"fmt", "ver", "kind", "updated_at", "data"})
        self.assertEqual(env["fmt"], "estate.data")
        self.assertEqual(env["ver"], 1)
        self.assertEqual(env["data"], {"a": 1})

    def test_save_load_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "state.json")
            ed.save(p, "x.state", {"n": 7})
            self.assertEqual(ed.load(p, "x.state"), {"n": 7})

    def test_kind_mismatch_defaults_loud(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "state.json")
            ed.save(p, "x.state", {"n": 1})
            self.assertIsNone(ed.load(p, "other.kind"))

    def test_legacy_bare_payload_loads_and_migrates(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "state.json")
            with open(p, "w") as f:  # pre-envelope era
                json.dump({"legacy": True}, f)
            self.assertEqual(ed.load(p, "x.state"), {"legacy": True})
            ed.migrate(p, "x.state")
            with open(p) as f:
                env = json.load(f)
            self.assertEqual(env["fmt"], "estate.data")
            self.assertEqual(env["data"], {"legacy": True})

    def test_corrupt_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "state.json")
            with open(p, "w") as f:
                f.write("{not json")
            self.assertIsNone(ed.load(p, "x.state"))

    def test_newer_ver_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "state.json")
            with open(p, "w") as f:
                json.dump(
                    {
                        "fmt": "estate.data",
                        "ver": 99,
                        "kind": "x.state",
                        "updated_at": "t",
                        "data": {},
                    },
                    f,
                )
            self.assertIsNone(ed.load(p, "x.state"))


class SpoolManifestTests(unittest.TestCase):
    def _write_batch(self, d: Path) -> tuple[Path, str, ed.ManifestData]:
        spool = d / "batch.jsonl"
        with ed.JsonlWriter(spool) as w:
            for i in range(3):
                w.write({"i": i})
        man = ed.ManifestData(
            file=spool.name,
            records=3,
            sha256=ed.sha256_file(spool),
            as_of="2026-12-31T00:00:00Z",
            producer="contract-test",
            registry="uk",
        )
        mpath = ed.write_manifest(spool, man, kind="selftest.raw.manifest")
        return spool, mpath, man

    def test_jsonl_and_sha(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool, _, _ = self._write_batch(Path(td))
            self.assertEqual(ed.count_lines(spool), 3)
            self.assertEqual([r["i"] for r in ed.read_jsonl(spool)], [0, 1, 2])

    def test_manifest_envelope_schema(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool, mpath, _ = self._write_batch(Path(td))
            env = json.loads(Path(mpath).read_text())
            self.assertEqual(env["fmt"], "estate.data")
            self.assertEqual(env["ver"], 1)
            self.assertEqual(env["kind"], "selftest.raw.manifest")
            self.assertEqual(env["data"]["registry"], "uk")
            self.assertEqual(env["data"]["producer"], "contract-test")
            # manifest lands only as valid complete JSON (atomic write)
            self.assertIn("sha256", env["data"])

    def test_verify_passes_on_intact_batch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool, mpath, _ = self._write_batch(Path(td))
            self.assertTrue(ed.verify_manifest(spool, mpath))
            self.assertTrue(ed.verify_manifest(spool))  # default sibling path

    def test_verify_refuses_wrong_count(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool, _, man = self._write_batch(Path(td))
            bad = ed.ManifestData(**{**man.__dict__, "records": 4})
            m2 = ed.write_manifest(spool, bad, kind="selftest.raw.manifest")
            self.assertFalse(ed.verify_manifest(spool, m2))

    def test_verify_refuses_wrong_sha(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool, _, man = self._write_batch(Path(td))
            bad = ed.ManifestData(**{**man.__dict__, "sha256": "0" * 64})
            m2 = ed.write_manifest(spool, bad, kind="selftest.raw.manifest")
            self.assertFalse(ed.verify_manifest(spool, m2))

    def test_verify_refuses_missing_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool, _, _ = self._write_batch(Path(td))
            os.unlink(spool.with_name(spool.name + ".manifest.json"))
            self.assertFalse(ed.verify_manifest(spool))

    def test_verify_refuses_non_manifest_kind(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            spool, _, man = self._write_batch(Path(td))
            m2 = ed.write_manifest(spool, man, kind="selftest.state")
            self.assertFalse(ed.verify_manifest(spool, m2))

    def test_topic_grammar(self) -> None:
        self.assertEqual(ed.topic_for("reggap.raw.manifest"), "data.reggap.batch")
        self.assertEqual(ed.topic_for("fleet.raw.manifest"), "data.fleet.batch")


class _Bus(http.server.BaseHTTPRequestHandler):
    seen: list[tuple[str, bytes, str | None]] = []
    status = 200

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", 0))
        _Bus.seen.append(
            (self.path, self.rfile.read(length), self.headers.get("Authorization"))
        )
        self.send_response(_Bus.status)
        self.end_headers()

    def log_message(self, format: str, *args: Any) -> None:  # noqa: N802
        pass


class NotifyTests(unittest.TestCase):
    def setUp(self) -> None:
        _Bus.seen = []
        _Bus.status = 200
        self.server = http.server.HTTPServer(("127.0.0.1", 0), _Bus)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self) -> None:
        self.server.shutdown()

    def test_notify_posts_envelope_with_token(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tf = Path(td) / "token"
            tf.write_text("sekrit\n")
            ok = ed.notify_eventbus(
                "data.selftest.batch",
                ed.envelope("selftest.raw.manifest", {"records": 1}),
                url=f"http://127.0.0.1:{self.port}",
                token_file=str(tf),
                attempts=1,
            )
        self.assertTrue(ok)
        path, body, auth = _Bus.seen[0]
        self.assertEqual(path, "/publish/data.selftest.batch")
        env = json.loads(body)
        self.assertEqual(env["fmt"], "estate.data")
        self.assertEqual(auth, "Bearer sekrit")

    def test_notify_retries_then_succeeds(self) -> None:
        _Bus.status = 503
        import threading as _t

        def _flip() -> None:
            import time

            time.sleep(1.2)
            _Bus.status = 200

        _t.Thread(target=_flip, daemon=True).start()
        ok = ed.notify_eventbus(
            "data.selftest.batch",
            {"fmt": "estate.data"},
            url=f"http://127.0.0.1:{self.port}",
            attempts=3,
            timeout=5,
        )
        self.assertTrue(ok)
        self.assertGreaterEqual(len(_Bus.seen), 2)

    def test_notify_unreachable_returns_false_never_raises(self) -> None:
        # port 1 on localhost: closed; bounded backoff keeps this fast enough
        ok = ed.notify_eventbus(
            "data.selftest.batch",
            {"fmt": "estate.data"},
            url="http://127.0.0.1:1",
            attempts=1,
            timeout=1,
        )
        self.assertFalse(ok)

    def test_notify_unconfigured_is_false_not_error(self) -> None:
        old = os.environ.pop("EVENTBUSD_URL", None)
        try:
            self.assertFalse(ed.notify_eventbus("data.x.batch", {}))
        finally:
            if old is not None:
                os.environ["EVENTBUSD_URL"] = old


if __name__ == "__main__":
    unittest.main()
