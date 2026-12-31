# AGENTS.md - estate-data-py

Canonical Python estate.data module (SIGNAL-STANDARD SIG-1..SIG-5):
envelope save/load, scrape spool, batch manifest, verify, best-effort
eventbus emit. Rust reference: `clawdius-core::datafmt`.

| Registry | |
|---|---|
| area | data |
| status | support |
| crates.io | none (Python) |

## Hard rules

1. **One file.** The whole module lives in
   `src/estate_data/__init__.py`; consumers vendor that file and pin
   its sha256. Splitting it breaks every vendored copy.
2. **stdlib only.** No runtime dependencies: scrapers and GH Actions
   consume this with zero installs (EP-3 evidence: reggap, sweep).
3. **Never raise out of `notify_eventbus`** (SIG-5): the spool is the
   durable truth; the bus is best-effort. Loud stderr, boolean return.
4. **Envelope invariants** (data-envelope.md): kind-validated loads,
   `ver` bump on breaking payload changes, atomic writes, deterministic
   bytes.

## Canon

Validation: `make ci` (= ruff format-check + ruff check + pytest).
Python gate: shared `python-kit.yml` workflow. Standard:
`ext:engineering-standards/docs/SIGNAL-STANDARD.md`.
