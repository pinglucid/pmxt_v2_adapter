# pmxt-v2-adapter

[![CI](https://img.shields.io/github/actions/workflow/status/pinglucid/pmxt_v2_adapter/ci.yml?branch=main&label=CI)](https://github.com/pinglucid/pmxt_v2_adapter/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)]()
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A compatibility adapter that converts PMXT v2 Parquet into the legacy v1 event schema.

It reconstructs the original five-column v1 layout, including the JSON `data` payload that legacy consumers expect, so existing v1-era ingestion, replay, and analysis pipelines continue to work without code changes.

**Schema source:** the adapter tracks the v2 spec published at [archive.pmxt.dev/docs/v2-data-overview](https://archive.pmxt.dev/docs/v2-data-overview) (16 typed columns). See [`SCHEMA_DIFF.md`](SCHEMA_DIFF.md) for the column-by-column mapping to v1. Output verified against real v1 Parquet during the April 13–15, 2026 overlap window.

## Table of contents

- [Why this project exists](#why-this-project-exists)
- [Features](#features)
- [Requirements](#requirements)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Command reference](#command-reference)
- [Output format](#output-format)
- [The YES/NO side-map](#the-yesno-side-map)
- [Validation](#validation)
- [Performance](#performance)
- [Project structure](#project-structure)
- [Related documentation](#related-documentation)
- [External references](#external-references)
- [Glossary](#glossary)
- [Contributing](#contributing)
- [Changelog](#changelog)
- [License](#license)

## Why this project exists

PMXT v2 introduced a new archive format. The typed columnar layout is an improvement in its own right, but it is a breaking change for pipelines built around the older schema.

`pmxt-v2-adapter` restores the v1 shape from v2 inputs so you can:

- Keep existing v1 consumers running unchanged.
- Replay historical order-book data with legacy tooling.
- Migrate archive sources without rewriting downstream code.
- Validate v2 data against known v1 behavior.

## Features

- Converts PMXT v2 hourly Parquet into the legacy v1 schema (5-column shape + JSON payload).
- Supports local, batch, and download-plus-convert flows.
- Builds the `asset_id → {market_id, side}` side-map from v2 alone via Polymarket's Gamma API — v1 files not required. Offline v1-scan and hybrid paths also supported.
- Validated against real v1 output (see [Validation](#validation)) and replay-tested with a v1-era consumer.

## Requirements

The repository contains two entry points with different dependency scopes.

| Script | Purpose | Dependencies |
|---|---|---|
| `v2_to_v1_adapter.py` | Convert v2 → v1, download v2 files, extract condition IDs from v2, and (optional) scan v1 parquet to build a side-map | Python 3.11+, `polars >= 1.0`, `pyarrow >= 15` |
| `extend_side_map_gamma.py` | Build or extend a side-map via Polymarket's Gamma API — the v2-only path | Python 3.11+ standard library only |

`requirements.txt` covers the first. The Gamma script is stdlib-only and can run in any minimal Python environment.

## Installation

```bash
pip install -r requirements.txt
```

## Quick start

The typical workflow is three commands — build a side-map from v2 data via Gamma, then convert v2 hours on demand. No v1 files needed.

```bash
# Step 1 — list distinct condition IDs in the v2 hour you want to convert.
python v2_to_v1_adapter.py extract-market-ids \
    --input v2_hour.parquet \
    --output condition_ids.txt

# Step 2 — build the side-map from Gamma.
python extend_side_map_gamma.py \
    --side-map side_map.json \
    --condition-ids condition_ids.txt

# Step 3 — convert the v2 hour into v1 shape.
python v2_to_v1_adapter.py convert \
    --input v2_hour.parquet \
    --output v1_shape.parquet \
    --side-map side_map.json
```

Steps 1 and 2 together usually run in minutes; the Gamma call is rate-limited to 100 ms per request by default. Once `side_map.json` is built it can be reused across any number of v2 hour conversions and extended incrementally as new markets appear.

If v1 Parquet files are available to you, scanning them is faster than Gamma calls. See the [**Building the side-map**](#building-the-side-map) section for that path and for combining both sources.

## Command reference

### Convert a local v2 file

```bash
python v2_to_v1_adapter.py convert \
    --input v2.parquet \
    --output v1_shape.parquet \
    --side-map side_map.json
```

### Batch-convert a directory of v2 files

```bash
python v2_to_v1_adapter.py batch \
    --input-dir v2_raw/ \
    --output-dir v1_shape/ \
    --side-map side_map.json
```

### Download a v2 file without converting

```bash
python v2_to_v1_adapter.py download \
    --stamp 2026-04-15T17 \
    --output raw.parquet
```

### Download and convert in one step

```bash
python v2_to_v1_adapter.py download-and-convert \
    --stamp 2026-04-15T17 \
    --output v1_shape.parquet \
    --side-map side_map.json
```

### Extract distinct condition IDs from a v2 file

First step of the v2-only side-map bootstrap. Pipe the output into `extend_side_map_gamma.py`.

```bash
python v2_to_v1_adapter.py extract-market-ids \
    --input v2.parquet \
    --output condition_ids.txt
```

### Build the side-map from v2 data via Gamma

Second step of the v2-only side-map bootstrap. Takes a file of condition IDs (one per line) and queries Polymarket's Gamma API for each, writing the resulting `side_map.json`. Creates the file if it does not exist and extends it idempotently on re-runs.

```bash
python extend_side_map_gamma.py \
    --side-map side_map.json \
    --condition-ids condition_ids.txt
```

### Build the side-map from historical v1 files

Offline alternative when v1 Parquet files are available; no Gamma calls required.

```bash
python v2_to_v1_adapter.py build-side-map \
    --input "/path/to/v1_files/*.parquet" \
    --output side_map.json
```

## Output format

The adapter writes v1-shaped Parquet with five non-nullable columns:

| Column | Type |
|---|---|
| `timestamp_received` | `timestamp[ms, UTC]` |
| `timestamp_created_at` | `timestamp[ms, UTC]` |
| `market_id` | `string` (`"0x"` + 64 hex chars) |
| `update_type` | `string` (`price_change` or `book_snapshot`) |
| `data` | `string` (JSON payload) |

### `price_change` payload

A `price_change` event contains ten keys:

```json
{
  "update_type": "price_change",
  "market_id": "0x…",
  "token_id": "…",
  "side": "YES",
  "best_bid": "0.043",
  "best_ask": "0.045",
  "timestamp": 1776155953.670,
  "change_price": "0.047",
  "change_size": "42.6",
  "change_side": "SELL"
}
```

### `book_snapshot` payload

A `book_snapshot` event contains nine keys:

```json
{
  "update_type": "book_snapshot",
  "market_id": "0x…",
  "token_id": "…",
  "side": "YES",
  "best_bid": "0.05",
  "best_ask": "0.5",
  "timestamp": 1776154972.249,
  "bids": [["0.01", "2228.02"], ["0.02", "256.03"], ["0.05", "14.48"]],
  "asks": [["0.99", "3763"], ["0.98", "59.68"], ["0.5", "…"]]
}
```

### Compatibility guarantees

Several format details are intentionally load-bearing and match real v1 output:

- Prices and sizes are serialized as shortest-form decimal strings. `0.05` is preserved as `"0.05"` rather than `"0.0500"`, and integer zero as `"0"` rather than `"0.0"`.
- Trailing zeros are removed, so `42.600000` is emitted as `"42.6"`.
- `bids` and `asks` are two-element string pairs ordered worst-first and best-last, which means `bids[-1][0]` is the best bid and `asks[-1][0]` is the best ask.
- On `book_snapshot` events, `best_bid` and `best_ask` are JSON `null` when the corresponding side of the book is empty.
- `timestamp` is a Python float in Unix seconds. v2 stores millisecond precision (v1 carried microseconds), so converted output has at most millisecond resolution — sufficient for typical book-reconstruction use cases.
- `side` refers to the outcome token (`YES` or `NO`), not the trade direction. The trade direction appears separately as `change_side` on `price_change` events.

## The YES/NO side-map

v1 stored the outcome token label (`YES` or `NO`) directly in the JSON payload. v2 drops this field and stores only the numeric `asset_id`. Recovering the label requires a lookup against the market's `(conditionId, outcomeIndex) → asset_id` mapping.

The `--side-map` argument takes a JSON file keyed by `asset_id`:

```json
{
  "44554681108074793313893626424278471150091658237406724818592366780413111952248": {
    "market_id": "0x00000977017fa72fb6b1908ae694000d3b51f442c2552656b10bdbbfd16ff707",
    "side": "YES"
  },
  "114528627098181527180076013437205839368323282497361602702800503052375432480589": {
    "market_id": "0x281565cae359040475640be8bc20f4efe15245fe0251805fd338fb1a3e45ffae",
    "side": "NO"
  }
}
```

Each market contributes exactly two entries — one per outcome token. When an `asset_id` is not present in the map, the adapter emits `side=""`; downstream consumers that filter on `side ∈ {"YES", "NO"}` will skip those rows, which is the expected behavior for partially-mapped data.

### Building the side-map

Two supported paths, both producing the same JSON file format:

- **Path A — Gamma API (v2-only).** `extract-market-ids` → `extend_side_map_gamma.py`. Shown in the [Quick start](#quick-start) above.
- **Path B — v1 Parquet scan (offline).** `build-side-map` scans historical v1 files; each v1 event carries `(market_id, token_id, side)` in its JSON payload.
- **Hybrid.** Run Path B first (offline, no rate limits), then Path A to cover condition IDs v1 didn't see. v1-derived entries always win over Gamma-derived ones.

See [`SIDE_MAP.md`](SIDE_MAP.md) for step-by-step workflows, the `_derive_yes_no` rule, expected coverage numbers, and the discovery-to-extension pattern.

## Validation

> **What can and cannot be re-measured.** v1 ingest stopped at `2026-04-15T08`, so any v1-vs-v2 comparison is only possible within the `2026-04-13T19` → `2026-04-15T08` overlap window. Per-field agreement numbers, asset-ID overlap, and label-flip counts in this section are anchored to that window and **cannot be re-computed on newer v2 data because there is no newer v1**. Structural invariants (schema, JSON keys, decimal formatting, book ordering, empty-book handling) were re-verified on the current 16-column v2 (`2026-04-22T16`, 82.4M rows) — see [`VALIDATION.md`](VALIDATION.md) §9 for the current-era summary.

Pre-drift validation reference files (18-column v2 era):

- `polymarket_orderbook_2026-04-14T08.parquet` (v1, 944.9 MB, 45,480,186 rows)
- `polymarket_orderbook_2026-04-15T17.parquet` (v2, 345.0 MB, 64,758,277 rows)

Cross-version consistency checks were run on the overlapping `2026-04-14T08` hour, where both v1 and v2 emitted data.

### Structural validation

All schema fields, JSON key sets, value formats, and edge cases match real v1 output:

| Property | Result |
|---|---|
| Parquet schema (column names, types, nullability) | exact match |
| `price_change` JSON keys | 10 / 10 |
| `book_snapshot` JSON keys | 9 / 9 |
| Book ordering (`bids[-1][0] == best_bid`) | 200 / 200 |
| Integer-zero formatting (`"0"` vs `"0.0"`) | 40,423 `"0"` cases, 0 `"0.0"` |
| Empty-book `best_bid` / `best_ask` as `null` | 23 / 23 |
| Replay through a v1-era book-reconstruction consumer | accepted and rebuilt |

### Gamma-derived side-map agreement with v1

End-to-end validation on the full `2026-04-15T17` hour (49,426 distinct condition IDs, 64.76M events, standalone v2-only side-map). Two measurements are shown — the original, and a fresh re-validation on the same archive data against the same v1 reference (see below for why the numbers improved):

| Property | Original measurement | Re-validation (2026-04-23) |
|---|---|---|
| Market coverage via Gamma | 49,396 / 49,426 (**99.94%**) | 49,408 / 49,426 (**99.96%**) |
| Asset_id overlap with v1 | 48,100 shared | 43,138 shared |
| Label match vs v1 | 47,946 (**99.68%**) | 43,136 (**99.995%**) |
| Label flips vs v1 | 154 asset_ids / 77 markets | **2 asset_ids / 1 market** |

> **Re-validation notes.** The original measurements are from when the repo was first set up. Re-running the full Gamma build + v1 cross-check today against the identical archive files yields much better agreement: the 77 previously-flipped Up/Down 15-min crypto markets all now match v1's labels — Gamma appears to have reconciled its `outcomes` encoding for those markets upstream, so the `_derive_yes_no` positional-fallback rule no longer disagrees on them. The single remaining flipped market is an NBA Over/Under (`"Over 5.5"` / `"Under 5.5"`), an outlier not part of the original Up/Down cluster. The shared-asset-id pool shrank from 48,100 → 43,138 because ~5,000 v1 markets no longer appear in Gamma (likely archived upstream). The adapter's behavior is unchanged; the improvement is on the Gamma side.
>
> **What cannot be re-measured** — because v1 ingest stopped at `2026-04-15T08`, all v1-vs-v2 agreement numbers in this repo are anchored to the overlap window and cannot be re-measured on v2 hours after the cutoff. The re-validation above is against the same frozen v1 reference file (`2026-04-14T08.parquet`), which still exists in the v1 archive.

The 77 flipped markets are almost entirely `["Up","Down"]` crypto markets (BTC/ETH/SOL/XRP 15-min), where v1's ingest pipeline used two internal conventions distinguishable only by slug pattern (`*-updown-15m-*` vs `*-up-or-down-*`). A single outcome-based rule in Gamma metadata cannot reproduce both conventions, so the adapter uses the positional fallback that minimizes total flip count. See [`SIDE_MAP.md`](SIDE_MAP.md) for the precise rule and [the hybrid path](#building-the-side-map) for users who need exact v1 parity.

### Cross-version agreement

A 2M-row join against real v1 data (same hour, `(market_id, token_id, event_timestamp_ms)` key) shows high agreement on state-like fields (`side` 93.78%, `best_bid`/`best_ask` ~90.5%) and lower agreement on delta-like fields (`change_price`/`change_size`/`change_side`). The delta divergence is an upstream artifact — the CLOB fires multiple level changes within a single millisecond and v1/v2 capture different subsets; both streams rebuild the same book when replayed end-to-end.

> Figures were measured on the pre-drift 18-column v2. The join key did not change in the drift, so the numbers still apply under the current 16-column schema. See [`VALIDATION.md`](VALIDATION.md) for full methodology and per-field tables.

## Performance

Single-threaded on a MacBook M1 Pro (16 GB), per v2 hour:

| Stage | Cost |
|---|---|
| Download | 290–345 MB in roughly 5 seconds |
| Convert | approximately 5.5 minutes for 64M rows (measured: 324 s) |
| Memory peak | approximately 3 GB (one row group in flight) |

Extrapolated across the full v2 archive (roughly 720 hours at 300 MB per file, or 216 GB total), conversion takes on the order of 66 CPU-hours single-threaded, or 13 hours across a five-worker pool.

## Project structure

```text
pmxt_v2_adapter/
├── v2_to_v1_adapter.py         # adapter, downloader, and v1-scan side-map builder
├── extend_side_map_gamma.py    # stdlib-only Gamma API extender for v2-only markets
├── readme_analyzer.py          # stdlib-only README rubric scorer
├── README.md                   # project overview and usage
├── SCHEMA_DIFF.md              # column-by-column v1 vs v2 reference
├── SIDE_MAP.md                 # side-map format, builder, and Gamma workflow
├── VALIDATION.md               # validation methodology and detailed results
├── requirements.txt            # runtime dependencies (adapter only)
├── LICENSE                     # MIT license
├── .github/workflows/ci.yml    # GitHub Actions CI (syntax + CLI sanity)
└── .gitignore
```

## Related documentation

- [`SCHEMA_DIFF.md`](SCHEMA_DIFF.md) — v1 vs v2 schema comparison.
- [`SIDE_MAP.md`](SIDE_MAP.md) — full side-map documentation, builder workflow, and Gamma API extension.
- [`VALIDATION.md`](VALIDATION.md) — validation methodology and detailed results.

## External references

- **v2 schema spec (authoritative source)** — [archive.pmxt.dev/docs/v2-data-overview](https://archive.pmxt.dev/docs/v2-data-overview) — canonical column list, types, and per-event population rules. The adapter tracks this spec; any drift there is what this project absorbs.
- **PMXT archive index** — [archive.pmxt.dev/Polymarket/](https://archive.pmxt.dev/Polymarket/)
- **v1 archive URL** — `https://r2.pmxt.dev/polymarket_orderbook_{YYYY-MM-DDTHH}.parquet`
- **v2 archive URL** — `https://r2v2.pmxt.dev/polymarket_orderbook_{YYYY-MM-DDTHH}.parquet`
- **Polymarket Gamma API** — `https://gamma-api.polymarket.com/markets` (use `?condition_ids=…` (plural, snake_case) or `?slug=…`; the singular `?conditionId=` is silently ignored)
- **Polymarket developer docs** — [docs.polymarket.com](https://docs.polymarket.com/)

## Glossary

| Term | Definition |
|---|---|
| **PMXT** | Polymarket Exchange Tape — the archived order-book event stream published by pmxt.dev. |
| **v1 / v2** | Schema versions of the PMXT archive. v1 uses a five-column layout with a JSON `data` blob; v2 uses a 16-column typed columnar layout introduced in April 2026 (scalar decimal columns plus two pre-serialized JSON-string columns `bids` and `asks` for order-book depth). |
| **asset\_id** | The numeric ERC-1155 token ID identifying one outcome token within a binary market (e.g. the YES token). Stored as a decimal string. |
| **condition ID** | Polymarket's on-chain market identifier (a 32-byte hex string) used as the key in Gamma API queries. |
| **side-map** | A JSON file keyed by `asset_id` that maps each token to its `market_id` and `side` label (`YES` or `NO`). Required to reproduce v1's `side` field from v2 data. |
| **Gamma API** | Polymarket's off-chain market-metadata REST API (`gamma-api.polymarket.com`). Used to resolve `(conditionId, outcomeIndex) → asset_id` mappings without v1 data. |
| **book\_snapshot / price\_change** | The two v1 event types. A `book_snapshot` captures the full order-book depth; a `price_change` captures a single level update. |

## Contributing

Bug reports and small, well-scoped patches are welcome via issues and pull requests. Before opening a PR, please run `python readme_analyzer.py README.md` if your change touches the README, and ensure `python -m py_compile` succeeds on any modified script. The CI checks the same. For larger changes, please open an issue first to discuss scope.

## Changelog

Notable changes are recorded in git log. There is no separate CHANGELOG file at this time.

## License

Released under the [MIT License](LICENSE).
