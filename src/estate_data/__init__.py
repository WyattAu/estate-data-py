"""estate_data - the canonical Python estate.data module.

Python twin of `clawdius-core::datafmt` (the Rust reference) plus the
scrape-signal producer contract (SIGNAL-STANDARD.md SIG-1..SIG-5):

  envelope/save/load/migrate   single-file durable state (SIG-1)
  JsonlWriter                  append-only spool, fsync per chunk (SIG-2)
  ManifestData/write_manifest  batch manifest, atomic, after completion (SIG-2, SIG-3)
  verify_manifest              refuse a batch whose sha256/records disagree (SIG-2)
  notify_eventbus              one best-effort POST per completed batch (SIG-4, SIG-5)
  bridge_supabase              pull a Supabase table into spool+manifest+batch event

Consumers vendor this file (src/estate_data/__init__.py) and pin it by
sha256 in their own contract tests; see SIGNAL-STANDARD.md.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

FMT = "estate.data"
VER = 1


def _loud(msg: str) -> None:
    print(f"estate_data: {msg}", file=sys.stderr)


def _now_rfc3339() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


# --- single-file durable state (the datafmt twin) --------------------------


def envelope(kind: str, data: dict[str, Any]) -> dict[str, Any]:
    """The estate.data v1 envelope around `data`."""
    return {
        "fmt": FMT,
        "ver": VER,
        "kind": kind,
        "updated_at": _now_rfc3339(),
        "data": data,
    }


def save(path: str, kind: str, data: dict[str, Any]) -> None:
    """Atomic, deterministic (sorted keys), envelope-wrapped write."""
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(envelope(kind, data), f, sort_keys=True)
    os.replace(tmp, path)


def load(path: str, kind: str, default: Any = None) -> Any:
    """Load a state file: envelope (kind-validated) or legacy bare payload.

    Corrupt/wrong-kind/newer-ver -> default, LOUD on stderr. Legacy bare
    payloads are returned as-is (they wrap on next save).
    """
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except FileNotFoundError:
        return default
    except json.JSONDecodeError as e:
        _loud(f"{path}: corrupt JSON ({e}); starting from default")
        return default
    if isinstance(d, dict) and d.get("fmt") == FMT:
        if d.get("kind") != kind:
            _loud(
                f"{path}: kind mismatch ({d.get('kind')!r} != {kind!r}); "
                "starting from default"
            )
            return default
        ver = d.get("ver", 0)
        if not isinstance(ver, int) or ver > VER:
            _loud(
                f"{path}: ver {ver!r} newer than known {VER}; defaulting "
                "(upgrade this reader)"
            )
            return default
        return d.get("data", default)
    return d  # legacy bare payload; wraps on next save


def migrate(path: str, kind: str) -> Any:
    """Load (any era) and re-save envelope-wrapped; returns the payload."""
    data = load(path, kind)
    if data is not None:
        save(path, kind, data)
    return data


# --- scrape spool + manifest (SIG-2, SIG-3) ---------------------------------


class JsonlWriter:
    """Append-only JSONL with per-chunk flush (resumability)."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = os.fspath(path)
        self.records = 0
        self._fh = open(self.path, "a", encoding="utf-8")

    def write(self, obj: dict[str, Any]) -> None:
        self._fh.write(json.dumps(obj, ensure_ascii=False) + "\n")
        self.records += 1
        if self.records % 5_000 == 0:
            self._fh.flush()
            os.fsync(self._fh.fileno())

    def close(self) -> None:
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._fh.close()

    def __enter__(self) -> JsonlWriter:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def sha256_file(path: str | os.PathLike[str], chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(os.fspath(path), "rb") as f:
        while True:
            block = f.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


@dataclass
class ManifestData:
    """One completed batch. `registry` is for registry scrapers (reggap's
    Rust contract requires it there); other producers leave it unset."""

    file: str
    records: int
    sha256: str
    as_of: str
    producer: str
    registry: str | None = None
    notes: str = ""

    def to_envelope(self, kind: str) -> dict[str, Any]:
        data: dict[str, Any] = {
            "file": self.file,
            "records": self.records,
            "sha256": self.sha256,
            "as_of": self.as_of,
            "producer": self.producer,
        }
        if self.registry is not None:
            data["registry"] = self.registry
        if self.notes:
            data["notes"] = self.notes
        return envelope(kind, data)


def manifest_path(jsonl_path: str | os.PathLike[str]) -> str:
    p = os.fspath(jsonl_path)
    return p + ".manifest.json"


def write_manifest(
    jsonl_path: str | os.PathLike[str], manifest: ManifestData, kind: str
) -> str:
    """Atomic manifest write (tmp + rename), envelope included. Call only
    after the spool is complete: a crashed run must leave no adoptable
    output."""
    out = manifest_path(jsonl_path)
    fd, tmp = tempfile.mkstemp(
        dir=os.path.dirname(out) or ".", prefix=".manifest.", suffix=".tmp"
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(manifest.to_envelope(kind), f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, out)
    finally:
        if os.path.exists(tmp):  # failed before replace: clean up
            os.unlink(tmp)
    return out


def read_jsonl(path: str | os.PathLike[str]) -> Iterator[dict[str, Any]]:
    with open(os.fspath(path), encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def count_lines(path: str | os.PathLike[str]) -> int:
    """Physical record count (lines); used for the manifest."""
    n = 0
    with open(os.fspath(path), "rb") as f:
        for _ in f:
            n += 1
    return n


def verify_manifest(
    jsonl_path: str | os.PathLike[str], manifest: str | os.PathLike[str] | None = None
) -> bool:
    """True iff the spool matches its manifest (SIG-2 refusal gate)."""
    p = os.fspath(jsonl_path)
    mpath = os.fspath(manifest) if manifest is not None else manifest_path(p)
    name = os.path.basename(p)
    try:
        with open(mpath, encoding="utf-8") as f:
            env = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        _loud(f"{mpath}: unreadable manifest ({e}); batch refused")
        return False
    if not isinstance(env, dict) or env.get("fmt") != FMT:
        _loud(f"{mpath}: not an estate.data envelope; batch refused")
        return False
    data = env.get("data")
    if not isinstance(data, dict):
        _loud(f"{mpath}: manifest data missing; batch refused")
        return False
    if not str(env.get("kind", "")).endswith(".raw.manifest"):
        _loud(f"{mpath}: kind {env.get('kind')!r} is not a raw manifest; refused")
        return False
    if data.get("file") != name:
        _loud(f"{mpath}: file {data.get('file')!r} != actual {name!r}; batch refused")
        return False
    digest = sha256_file(p)
    if data.get("sha256") != digest:
        _loud(f"{mpath}: sha256 mismatch; batch refused")
        return False
    if data.get("records") != count_lines(p):
        _loud(f"{mpath}: record count mismatch; batch refused")
        return False
    return True


# --- bus emission (SIG-4, SIG-5) --------------------------------------------


def topic_for(manifest_kind: str) -> str:
    """SIG-4: data.<source>.batch from a <source>.raw.manifest kind."""
    source = manifest_kind.split(".")[0]
    return f"data.{source}.batch"


def notify_eventbus(
    topic: str,
    payload: dict[str, Any],
    url: str | None = None,
    token_file: str | None = None,
    attempts: int = 3,
    timeout: float = 10.0,
) -> bool:
    """Best-effort POST of one envelope onto `topic` (SIG-4, SIG-5).

    Configuration: `url`/`token_file` args, else EVENTBUSD_URL and
    EVENTBUS_TOKEN_FILE (raw token file, 0600) or EVENTBUS_TOKEN env.
    Unconfigured -> False with one stderr line (producers without a bus
    are legitimate; silent loss is not). Returns True on a 2xx; retries
    with bounded backoff; NEVER raises - the spool is the truth (SIG-5).
    """
    url = url or os.environ.get("EVENTBUSD_URL")
    if not url:
        _loud(f"{topic}: EVENTBUSD_URL unset; batch stays spool-only")
        return False
    token = os.environ.get("EVENTBUS_TOKEN")
    tf = token_file or os.environ.get("EVENTBUS_TOKEN_FILE")
    if tf:
        try:
            with open(tf, encoding="utf-8") as f:
                token = f.read().strip()
        except OSError as e:
            _loud(f"{topic}: token file {tf} unreadable ({e}); sending unauthenticated")
            token = None
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    delay = 1.0
    last = "no attempt"
    for attempt in range(1, attempts + 1):
        req = urllib.request.Request(
            f"{url.rstrip('/')}/publish/{topic}",
            data=body,
            headers={
                "Content-Type": "application/json",
                **({"Authorization": f"Bearer {token}"} if token else {}),
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if 200 <= resp.status < 300:
                    return True
                last = f"HTTP {resp.status}"
        except (urllib.error.URLError, OSError) as e:
            last = str(e)
        if attempt < attempts:
            time.sleep(delay)
            delay *= 2
    _loud(
        f"{topic}: eventbus publish failed after {attempts} attempts ({last}); "
        "the manifest on disk remains the durable record"
    )
    return False


# --- Supabase silo bridge (data-scraper-agent output -> signal) -------------


def pull_supabase_table(
    base_url: str,
    table: str,
    api_key: str,
    *,
    select: str = "*",
    page_size: int = 1000,
    order: str | None = None,
    timeout: float = 30.0,
) -> Iterator[dict[str, Any]]:
    """Yield every row of a Supabase (PostgREST) table, paginated.

    PostgREST caps each response (1000 rows on hosted Supabase), so page
    with limit/offset until a short page arrives. Raises `RuntimeError`
    on a non-2xx response - a partial pull must surface, never look
    complete.
    """
    if page_size < 1:
        raise ValueError("page_size must be >= 1")
    offset = 0
    base = base_url.rstrip("/")
    while True:
        params = {"select": select, "limit": str(page_size), "offset": str(offset)}
        if order:
            params["order"] = order
        qs = "&".join(f"{k}={_quote(v)}" for k, v in params.items())
        req = urllib.request.Request(
            f"{base}/rest/v1/{_quote(table)}?{qs}",
            headers={
                "apikey": api_key,
                "Authorization": f"Bearer {api_key}",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read()
        except urllib.error.HTTPError as e:
            detail = e.read()[:200].decode("utf-8", "replace")
            raise RuntimeError(f"supabase {table}: HTTP {e.code}: {detail}") from e
        except (urllib.error.URLError, OSError) as e:
            raise RuntimeError(f"supabase {table}: {e}") from e
        rows = json.loads(body)
        if not isinstance(rows, list):
            raise RuntimeError(f"supabase {table}: expected a JSON array of rows")
        if not rows:
            return
        for row in rows:
            if not isinstance(row, dict):
                raise RuntimeError(f"supabase {table}: row is not a JSON object")
            yield row
        if len(rows) < page_size:
            return
        offset += len(rows)


def _quote(value: str) -> str:
    return urllib.parse.quote(value, safe="")


def bridge_supabase(
    base_url: str,
    table: str,
    api_key: str,
    spool_path: str | os.PathLike[str],
    *,
    source: str,
    as_of: str | None = None,
    notes: str = "",
    select: str = "*",
    page_size: int = 1000,
    order: str | None = None,
    notify: bool = True,
    eventbus_url: str | None = None,
    token_file: str | None = None,
) -> str | None:
    """Turn a Supabase table (data-scraper-agent silo) into a signal batch.

    The catalog skill's agents write final-state rows to Notion/Sheets/
    Supabase and are overwritten on skill update; this bridge leaves the
    skill untouched and reads its Supabase table instead: every row
    lands in an append-only JSONL spool (SIG-2), the manifest is written
    only after the last page (SIG-3), and the manifest envelope is
    published best-effort on `data.<source>.batch` (SIG-4, SIG-5).
    Returns the manifest path, or None when the table is empty.
    """
    spool = os.fspath(spool_path)
    written = 0
    with JsonlWriter(spool) as w:
        for row in pull_supabase_table(
            base_url,
            table,
            api_key,
            select=select,
            page_size=page_size,
            order=order,
        ):
            w.write(row)
            written += 1
    if written == 0:
        return None
    kind = f"{source}.raw.manifest"
    man = ManifestData(
        file=os.path.basename(spool),
        records=written,
        sha256=sha256_file(spool),
        as_of=as_of or _now_rfc3339(),
        producer=source,
        notes=notes,
    )
    mpath = write_manifest(spool, man, kind)
    if notify:
        notify_eventbus(
            topic_for(kind),
            man.to_envelope(kind),
            url=eventbus_url,
            token_file=token_file,
        )
    return mpath
