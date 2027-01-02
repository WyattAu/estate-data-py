# estate-data-py

Status: adopted 2026-12-31 · standard: `ext:engineering-standards/docs/SIGNAL-STANDARD.md` (SIG-1..SIG-5) ·
oracle: `make ci` (pytest contract tests)

The canonical Python **estate.data** module: the Python twin of
`clawdius-core::datafmt` plus the scrape-signal producer contract.

| Piece | Role | Standard |
|---|---|---|
| `envelope` / `save` / `load` / `migrate` | single-file durable state, atomic, kind-validated, loud on loss | SIG-1 |
| `JsonlWriter` | append-only spool, fsync per chunk | SIG-2 |
| `ManifestData` / `write_manifest` | batch manifest, atomic, written only after completion | SIG-2, SIG-3 |
| `verify_manifest` | refuse a batch whose sha256/records disagree | SIG-2 |
| `topic_for` / `notify_eventbus` | one best-effort `data.<source>.batch` POST per completed batch | SIG-4, SIG-5 |
| `pull_supabase_table` / `bridge_supabase` | read a Supabase (PostgREST) table into spool + manifest + batch event | SIG-2..SIG-5 |

## Supabase silo bridge (data-scraper-agent output)

The external `data-scraper-agent` catalog skill writes final-state rows to
Notion/Sheets/Supabase and is overwritten on update, so the estate does not
edit it. The bridge reads its Supabase table instead:

```console
python -m estate_data --source jobs --table jobs --spool out/jobs.jsonl
```

Rows land in the append-only JSONL spool, the manifest is written only after
the last page (a partial pull leaves no adoptable manifest), and the manifest
envelope is published best-effort on `data.<source>.batch`. Config:
`SUPABASE_URL` + `SUPABASE_SERVICE_ROLE_KEY` (or `SUPABASE_KEY`), plus the
eventbus env below.

## Vendoring (consumers)

Python consumers vendor the single module file and pin it:

1. Copy `src/estate_data/__init__.py` into your repo (e.g.
   `scrapers/common/estate_data.py` or `scripts/estate_data.py`).
2. Pin its sha256 in your contract test with a message naming the
   estate-data-py commit you vendored from; the test fails when the
   copy drifts.
3. Regrip and trade-tester follow this pattern; refresh by re-copying
   from a named commit and updating the pin.

## Config (bus emission)

| Env | Meaning |
|---|---|
| `EVENTBUSD_URL` | base URL, e.g. `http://127.0.0.1:9004` |
| `EVENTBUS_TOKEN_FILE` | raw token file (0600); estate-keys pattern |
| `EVENTBUS_TOKEN` | inline token fallback |

Emission is best-effort: the spool + manifest on disk are the durable
truth; a failed POST logs loudly and never fails the producer (SIG-5).

Apache-2.0.
