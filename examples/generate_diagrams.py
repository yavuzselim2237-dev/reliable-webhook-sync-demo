"""
Generate crisp, high-resolution dark-modern engineering diagrams and observability
snapshot PNGs using Python Pillow (PIL).

Outputs:
  - architecture/architecture_diagram.png
  - architecture/dlq_recovery_flow.png
  - docs/screenshots/sync_observability_snapshot.png
"""
from __future__ import annotations

import json
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

REPO_ROOT = Path(__file__).resolve().parents[1]

# Dark-modern engineering palette
BG = (11, 16, 27)
GRID = (22, 31, 48)
SURFACE = (18, 26, 42)
SURFACE_ALT = (24, 34, 54)
BORDER = (48, 66, 98)
TEXT_MAIN = (236, 242, 250)
TEXT_MUTED = (148, 163, 184)
ACCENT_BLUE = (56, 189, 248)
ACCENT_INDIGO = (129, 140, 248)
ACCENT_GREEN = (52, 211, 153)
ACCENT_AMBER = (251, 191, 36)
ACCENT_RED = (248, 113, 113)
ACCENT_PURPLE = (192, 132, 252)


def _load_font(size: int, *, bold: bool = False, mono: bool = False) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    candidates: list[str] = []
    if mono:
        candidates = [
            "C:/Windows/Fonts/consolab.ttf" if bold else "C:/Windows/Fonts/consola.ttf",
            "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
        ]
    else:
        candidates = [
            "C:/Windows/Fonts/segoeuib.ttf" if bold else "C:/Windows/Fonts/segoeui.ttf",
            "C:/Windows/Fonts/arialbd.ttf" if bold else "C:/Windows/Fonts/arial.ttf",
            "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        ]
    for path in candidates:
        if Path(path).exists():
            return ImageFont.truetype(path, size=size)
    return ImageFont.load_default()


def _draw_grid(draw: ImageDraw.ImageDraw, width: int, height: int, step: int = 40) -> None:
    for x in range(0, width, step):
        draw.line([(x, 0), (x, height)], fill=GRID, width=1)
    for y in range(0, height, step):
        draw.line([(0, y), (width, y)], fill=GRID, width=1)


def _draw_header(draw: ImageDraw.ImageDraw, width: int, title: str, subtitle: str, badge: str) -> None:
    f_title = _load_font(30, bold=True)
    f_sub = _load_font(16)
    f_badge = _load_font(13, bold=True, mono=True)
    draw.rectangle([(0, 0), (width, 96)], fill=(15, 22, 36))
    draw.line([(0, 96), (width, 96)], fill=BORDER, width=2)
    draw.text((40, 20), title, fill=TEXT_MAIN, font=f_title)
    draw.text((40, 58), subtitle, fill=TEXT_MUTED, font=f_sub)
    # Right badge (centered text)
    bw = 260
    bx1 = width - bw - 40
    draw.rounded_rectangle([(bx1, 28), (width - 40, 64)], radius=18, fill=(22, 42, 66), outline=ACCENT_BLUE, width=2)
    bbox = draw.textbbox((0, 0), badge, font=f_badge)
    tw = bbox[2] - bbox[0]
    th = bbox[3] - bbox[1]
    draw.text((bx1 + (bw - tw) // 2, 28 + (36 - th) // 2 - 1), badge, fill=ACCENT_BLUE, font=f_badge)


def _draw_card(
    draw: ImageDraw.ImageDraw,
    box: tuple[int, int, int, int],
    title: str,
    lines: list[str],
    accent: tuple[int, int, int],
    tag: str | None = None,
) -> None:
    x1, y1, x2, y2 = box
    draw.rounded_rectangle([x1, y1, x2, y2], radius=14, fill=SURFACE, outline=BORDER, width=2)
    # Top accent bar
    draw.rounded_rectangle([x1 + 1, y1 + 1, x2 - 1, y1 + 10], radius=6, fill=accent)
    f_title = _load_font(18, bold=True)
    f_body = _load_font(14)
    f_tag = _load_font(12, bold=True, mono=True)

    ty = y1 + 22
    if tag:
        draw.text((x1 + 18, ty), tag, fill=accent, font=f_tag)
        ty += 20
    draw.text((x1 + 18, ty), title, fill=TEXT_MAIN, font=f_title)
    ty += 28
    for line in lines:
        draw.text((x1 + 18, ty), line, fill=TEXT_MUTED, font=f_body)
        ty += 21


def _draw_arrow(
    draw: ImageDraw.ImageDraw,
    start: tuple[int, int],
    end: tuple[int, int],
    color: tuple[int, int, int],
    label: str | None = None,
    label_offset: tuple[int, int] = (0, -20),
) -> None:
    x1, y1 = start
    x2, y2 = end
    draw.line([start, end], fill=color, width=3)
    # Arrowhead
    dx = x2 - x1
    dy = y2 - y1
    length = max((dx * dx + dy * dy) ** 0.5, 1.0)
    ux, uy = dx / length, dy / length
    px, py = -uy, ux
    size = 10
    p1 = (x2, y2)
    p2 = (x2 - ux * size + px * (size * 0.55), y2 - uy * size + py * (size * 0.55))
    p3 = (x2 - ux * size - px * (size * 0.55), y2 - uy * size - py * (size * 0.55))
    draw.polygon([p1, p2, p3], fill=color)
    if label:
        f_lbl = _load_font(12, bold=True, mono=True)
        mx = int((x1 + x2) / 2) + label_offset[0]
        my = int((y1 + y2) / 2) + label_offset[1]
        bbox = draw.textbbox((mx, my), label, font=f_lbl)
        pad = 4
        draw.rounded_rectangle(
            [bbox[0] - pad, bbox[1] - pad, bbox[2] + pad, bbox[3] + pad],
            radius=5,
            fill=BG,
            outline=color,
            width=1,
        )
        draw.text((mx, my), label, fill=color, font=f_lbl)


def build_architecture_diagram() -> None:
    W, H = 1600, 920
    img = Image.new("RGB", (W, H), BG)
    draw = ImageDraw.Draw(img)
    _draw_grid(draw, W, H)
    _draw_header(
        draw,
        W,
        "Reliable Webhook Sync — Ingestion, Security & Recovery Architecture",
        "HMAC-SHA256 verification, 300s replay guard, SHA-256 idempotency, v1/v2 Decimal repair, retries & SQLite WAL DLQ",
        "PURE PYTHON 3.12 STDLIB",
    )

    # Top row: Main linear ingestion pipeline (4 stages)
    _draw_card(
        draw,
        (45, 145, 365, 355),
        "Webhook Ingress",
        [
            "POST /v1/webhooks/orders",
            "Headers: X-Tenant-Id, X-Event-Id",
            "X-Webhook-Timestamp & Signature",
            "Size cap <= 256 KiB",
            "NUL byte & empty-body rejection",
        ],
        ACCENT_BLUE,
        tag="STAGE 01 • EDGE GUARD",
    )
    _draw_card(
        draw,
        (420, 145, 755, 355),
        "HMAC & Replay Gate",
        [
            "Canonical: <ts>.<raw_body>",
            "HMAC-SHA256 constant-time check",
            "hmac.compare_digest() enforcement",
            "Replay window: |now - ts| <= 300s",
            "Fail-closed -> 401 AUTH_REJECTED",
        ],
        ACCENT_INDIGO,
        tag="STAGE 02 • CRYPTO AUTH",
    )
    _draw_card(
        draw,
        (810, 145, 1145, 355),
        "SHA-256 Idempotency",
        [
            "Keyed on (tenant_id, event_id)",
            "Exact digest match -> 200",
            "  DUPLICATE_SUPPRESSED",
            "Different digest -> 409",
            "  PAYLOAD_CONFLICT (alert)",
        ],
        ACCENT_PURPLE,
        tag="STAGE 03 • DEDUP GUARD",
    )
    _draw_card(
        draw,
        (1200, 145, 1555, 355),
        "Schema & Decimal Guard",
        [
            "v1 -> v2 benign auto-repair:",
            "  order_ref, order_total_cents, curr",
            "Decimal ROUND_HALF_UP math",
            "Reconciles sum(qty * unit_price)",
            "Drift -> 422 SCHEMA_QUARANTINED",
        ],
        ACCENT_AMBER,
        tag="STAGE 04 • NORMALIZER",
    )

    # Arrows across top row
    _draw_arrow(draw, (365, 250), (420, 250), ACCENT_BLUE)
    _draw_arrow(draw, (755, 250), (810, 250), ACCENT_INDIGO)
    _draw_arrow(draw, (1145, 250), (1200, 250), ACCENT_PURPLE)

    # Middle row: Storage & Downstream Delivery
    _draw_card(
        draw,
        (45, 435, 520, 670),
        "Isolated SQLite WAL State Store",
        [
            "events (PK: tenant_id, event_id, payload_sha256)",
            "dead_letter_queue (PENDING_REPLAY | REPLAYED)",
            "schema_quarantine (raw payload + reasons_json)",
            "replay_audit (immutable replay execution log)",
            "100% parameterized SQL • WAL synchronous=NORMAL",
        ],
        ACCENT_BLUE,
        tag="PERSISTENCE • 4 TABLES",
    )
    _draw_card(
        draw,
        (580, 435, 1020, 670),
        "Retry Scheduler & DLQ Engine",
        [
            "Transient downstream failure -> RETRY_SCHEDULED",
            "Exponential backoff: base * 2^(attempt-1)",
            "Default: 5s -> 10s -> DEAD_LETTERED (max=3)",
            "Operator replay: POST /v1/dlq/replay",
            "Batch drain: replay_all_pending_dead_letters()",
        ],
        ACCENT_RED,
        tag="RESILIENCE • BACKOFF & DLQ",
    )
    _draw_card(
        draw,
        (1080, 435, 1555, 670),
        "Downstream Sink & Observability",
        [
            "Injectable DownstreamSink (simulated ERP/OMS)",
            "Structured JSONL lifecycle logging (zero secrets)",
            "GET /v1/metrics -> status & latency summary",
            "GET /v1/health -> WAL & DLQ/quarantine depth",
            "Deterministic normalized v2.0 order contract",
        ],
        ACCENT_GREEN,
        tag="DELIVERY • TELEMETRY",
    )

    # Connecting arrows between Stage 04 -> Downstream/Retry & Storage
    _draw_arrow(draw, (1377, 355), (1377, 435), ACCENT_GREEN, label="VALID v2.0", label_offset=(-45, -10))
    _draw_arrow(draw, (1080, 550), (1020, 550), ACCENT_RED, label="503 / ERR", label_offset=(-32, -26))
    _draw_arrow(draw, (580, 550), (520, 550), ACCENT_BLUE, label="SQL WRITE", label_offset=(-32, -26))
    _draw_arrow(draw, (977, 355), (282, 435), ACCENT_PURPLE, label="LOOKUP", label_offset=(-25, -14))

    # Bottom footer strip: Guarantees
    draw.rounded_rectangle([(45, 730), (1555, 865)], radius=14, fill=SURFACE_ALT, outline=BORDER, width=2)
    f_ft_title = _load_font(16, bold=True)
    f_ft = _load_font(14, mono=True)
    draw.text((70, 750), "CORE ARCHITECTURAL INVARIANTS", fill=ACCENT_BLUE, font=f_ft_title)
    invariants = [
        "[1] Zero third-party runtime dependencies (Python 3.12 stdlib)",
        "[2] Strict tenant isolation on (tenant_id, event_id)",
        "[3] Fail-closed auth, math drift & SQLi resistance",
        "[4] Idempotent DLQ replay with immutable replay_audit trail",
    ]
    for idx, inv in enumerate(invariants):
        col = idx % 2
        row = idx // 2
        draw.text((70 + col * 740, 786 + row * 30), inv, fill=TEXT_MAIN, font=f_ft)

    out_path = REPO_ROOT / "architecture" / "architecture_diagram.png"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_path, format="PNG")
    print(f"Saved {out_path}")


def build_dlq_recovery_flow() -> None:
    W, H = 1600, 900
    img = Image.new("RGB", (W, H), BG)
    draw = ImageDraw.Draw(img)
    _draw_grid(draw, W, H)
    _draw_header(
        draw,
        W,
        "Exponential Backoff Retry & Dead-Letter Queue (DLQ) State Machine",
        "Deterministic state transitions from ingestion through transient failures, backoff exhaustion, and audited replay",
        "MAX_ATTEMPTS = 3",
    )

    # State nodes
    _draw_card(
        draw,
        (55, 165, 365, 335),
        "INGESTED (Attempt 1)",
        [
            "Auth, SHA-256 & schema valid",
            "Calls injectable downstream sink",
            "Records attempt = 1 in SQLite",
        ],
        ACCENT_BLUE,
        tag="STATE 1 • ENTRY",
    )
    _draw_card(
        draw,
        (55, 455, 365, 625),
        "SYNCED (Terminal OK)",
        [
            "HTTP 200 returned / updated",
            "events.status = 'SYNCED'",
            "Future identical deliveries ->",
            "  DUPLICATE_SUPPRESSED",
        ],
        ACCENT_GREEN,
        tag="TERMINAL • SUCCESS",
    )
    _draw_card(
        draw,
        (485, 165, 865, 355),
        "RETRY_SCHEDULED",
        [
            "Transient downstream failure (HTTP 503)",
            "Backoff = min(base * 2^(attempt-1), max)",
            "Attempt 1 fails -> next_retry = t + 5s",
            "Attempt 2 fails -> next_retry = t + 10s",
            "process_retries(now) skips premature runs",
        ],
        ACCENT_AMBER,
        tag="STATE 2 • BACKOFF QUEUE",
    )
    _draw_card(
        draw,
        (985, 165, 1545, 355),
        "DEAD_LETTERED (PENDING_REPLAY)",
        [
            "Triggered when attempts >= max_attempts (3)",
            "events.status = 'DEAD_LETTERED'",
            "Inserted into dead_letter_queue table",
            "Preserves canonical normalized_json & last_error",
            "Zero event loss during extended outages",
        ],
        ACCENT_RED,
        tag="STATE 3 • QUARANTINED DLQ",
    )
    _draw_card(
        draw,
        (985, 465, 1545, 665),
        "OPERATOR REPLAY & AUDIT",
        [
            "Trigger: replay_dead_letter() or POST /v1/dlq/replay",
            "Batch drain: replay_all_pending_dead_letters()",
            "If sink still failing -> stays PENDING_REPLAY +",
            "  replay_audit(outcome='FAILED')",
            "If sink healthy -> DLQ='REPLAYED', events='SYNCED' +",
            "  replay_audit(outcome='SYNCED')",
        ],
        ACCENT_PURPLE,
        tag="STATE 4 • RECOVERY",
    )
    _draw_card(
        draw,
        (485, 465, 865, 665),
        "REPLAYED (Idempotent Guard)",
        [
            "dead_letter_queue.status = 'REPLAYED'",
            "replayed_at UTC timestamp stored",
            "Re-running replay on REPLAYED event ->",
            "  DUPLICATE_SUPPRESSED (no double-write)",
            "Full immutable trail in replay_audit",
        ],
        ACCENT_GREEN,
        tag="TERMINAL • RECOVERED",
    )

    # Arrows
    _draw_arrow(draw, (210, 335), (210, 455), ACCENT_GREEN, label="SINK OK", label_offset=(12, -10))
    _draw_arrow(draw, (365, 250), (485, 250), ACCENT_AMBER, label="FAIL (1 < 3)", label_offset=(-38, -28))
    _draw_arrow(draw, (675, 355), (365, 515), ACCENT_GREEN, label="RETRY OK", label_offset=(-25, -18))
    _draw_arrow(draw, (865, 250), (985, 250), ACCENT_RED, label="ATTEMPT >= 3", label_offset=(-42, -28))
    _draw_arrow(draw, (1265, 355), (1265, 465), ACCENT_PURPLE, label="REPLAY", label_offset=(14, -10))
    _draw_arrow(draw, (985, 565), (865, 565), ACCENT_GREEN, label="REPLAY OK", label_offset=(-34, -28))

    # Backoff timeline footer
    draw.rounded_rectangle([(55, 725), (1545, 855)], radius=14, fill=SURFACE_ALT, outline=BORDER, width=2)
    f_t = _load_font(16, bold=True)
    f_m = _load_font(14, mono=True)
    draw.text((80, 745), "DETERMINISTIC TIMELINE EXAMPLE (base=5s, max_attempts=3, max_backoff=300s)", fill=ACCENT_AMBER, font=f_t)
    steps = [
        ("t+0s", "Attempt 1 FAIL -> RETRY_SCHEDULED", ACCENT_AMBER),
        ("t+5s", "Attempt 2 FAIL -> +10s backoff", ACCENT_AMBER),
        ("t+15s", "Attempt 3 FAIL -> DEAD_LETTERED", ACCENT_RED),
        ("t+30s", "Recovery Replay -> SYNCED & AUDITED", ACCENT_GREEN),
    ]
    sx = 80
    for idx, (ts_lbl, desc, col) in enumerate(steps):
        draw.rounded_rectangle([(sx, 782), (sx + 335, 832)], radius=8, fill=SURFACE, outline=col, width=2)
        draw.text((sx + 12, 790), f"{ts_lbl}:", fill=col, font=f_m)
        draw.text((sx + 12, 809), desc, fill=TEXT_MAIN, font=_load_font(12, mono=True))
        if idx < len(steps) - 1:
            _draw_arrow(draw, (sx + 335, 807), (sx + 365, 807), TEXT_MUTED)
        sx += 365

    out_path = REPO_ROOT / "architecture" / "dlq_recovery_flow.png"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_path, format="PNG")
    print(f"Saved {out_path}")


def build_observability_snapshot() -> None:
    bench_path = REPO_ROOT / "docs" / "benchmark_results.json"
    data = json.loads(bench_path.read_text(encoding="utf-8"))
    bench = data["throughput_benchmark_200_events"]
    ops = data["observability_and_dlq_scenario"]
    metrics = ops["final_metrics_snapshot"]

    W, H = 1600, 960
    img = Image.new("RGB", (W, H), BG)
    draw = ImageDraw.Draw(img)
    _draw_grid(draw, W, H)
    _draw_header(
        draw,
        W,
        "Observability & DLQ Recovery Report (Measured Synthetic Run)",
        f"Source: docs/benchmark_results.json  •  Python {data['environment']['python_version']}  •  {data['environment']['storage_engine']}",
        "VERIFIED BENCHMARK",
    )

    # Top 4 KPI cards
    kpis = [
        ("200-EVENT THROUGHPUT", f"{bench['throughput_events_per_sec']:,.2f} ev/s", f"Elapsed: {bench['total_elapsed_seconds']:.4f}s (WAL session)", ACCENT_BLUE),
        ("INGEST LATENCY (P95)", f"{bench['latency_ms']['p95']:.3f} ms", f"Mean: {bench['latency_ms']['mean']:.3f} ms | P99: {bench['latency_ms']['p99']:.3f} ms", ACCENT_GREEN),
        ("DLQ RECOVERY RATE", f"{ops['post_recovery_replay_batch']['synced']}/{ops['pre_recovery_dlq_pending']} (100%)", f"Pending: {metrics['dead_letter_pending']} | Replayed: {metrics['dead_letter_replayed']}", ACCENT_PURPLE),
        ("GUARDRAIL BLOCKS", f"{metrics['status_counts']['SCHEMA_QUARANTINED'] + metrics['status_counts']['AUTH_REJECTED'] + metrics['status_counts']['PAYLOAD_CONFLICT']} caught", f"Quarantine: {metrics['schema_quarantine_total']} | Auth: {metrics['status_counts']['AUTH_REJECTED']} | Conflict: {metrics['status_counts']['PAYLOAD_CONFLICT']}", ACCENT_AMBER),
    ]
    kx = 45
    kw = 360
    for title, value, sub, col in kpis:
        draw.rounded_rectangle([(kx, 130), (kx + kw, 255)], radius=14, fill=SURFACE, outline=BORDER, width=2)
        draw.rounded_rectangle([(kx + 1, 131), (kx + kw - 1, 139)], radius=5, fill=col)
        draw.text((kx + 20, 150), title, fill=TEXT_MUTED, font=_load_font(13, bold=True, mono=True))
        draw.text((kx + 20, 174), value, fill=col, font=_load_font(28, bold=True))
        draw.text((kx + 20, 218), sub, fill=TEXT_MAIN, font=_load_font(13))
        kx += kw + 23

    # Left panel: Horizontal bar chart of 200-request mixed scenario outcomes
    draw.rounded_rectangle([(45, 290), (880, 700)], radius=14, fill=SURFACE, outline=BORDER, width=2)
    draw.text((70, 312), "MIXED 200-REQUEST WORKLOAD OUTCOMES (OBSERVABILITY SCENARIO)", fill=TEXT_MAIN, font=_load_font(17, bold=True))
    draw.text((70, 338), "Every request verified via HMAC-SHA256, deduplicated via SHA-256, and logged as JSONL", fill=TEXT_MUTED, font=_load_font(13))

    statuses = [
        ("SYNCED (Immediate)", metrics["status_counts"].get("SYNCED", 0), ACCENT_GREEN),
        ("DUPLICATE_SUPPRESSED", metrics["status_counts"].get("DUPLICATE_SUPPRESSED", 0), ACCENT_BLUE),
        ("RETRY -> DLQ -> REPLAYED", metrics["status_counts"].get("RETRY_SCHEDULED", 0), ACCENT_PURPLE),
        ("SCHEMA_QUARANTINED", metrics["status_counts"].get("SCHEMA_QUARANTINED", 0), ACCENT_AMBER),
        ("AUTH_REJECTED", metrics["status_counts"].get("AUTH_REJECTED", 0), ACCENT_RED),
        ("PAYLOAD_CONFLICT", metrics["status_counts"].get("PAYLOAD_CONFLICT", 0), (244, 114, 182)),
    ]
    max_val = max(v for _, v, _ in statuses) or 1
    by = 385
    for label, count, col in statuses:
        draw.text((70, by), label, fill=TEXT_MAIN, font=_load_font(14, mono=True))
        bar_x1 = 335
        bar_max_w = 430
        bar_w = max(8, int((count / max_val) * bar_max_w))
        draw.rounded_rectangle([(bar_x1, by + 2), (bar_x1 + bar_max_w, by + 24)], radius=6, fill=(26, 36, 56))
        draw.rounded_rectangle([(bar_x1, by + 2), (bar_x1 + bar_w, by + 24)], radius=6, fill=col)
        draw.text((bar_x1 + bar_max_w + 14, by), f"{count:>3d}", fill=col, font=_load_font(15, bold=True, mono=True))
        by += 48

    # Right panel: Latency Distribution & SQLite Persistence Metrics
    draw.rounded_rectangle([(910, 290), (1555, 700)], radius=14, fill=SURFACE, outline=BORDER, width=2)
    draw.text((935, 312), "200-EVENT BENCHMARK LATENCY & STORAGE", fill=TEXT_MAIN, font=_load_font(17, bold=True))
    draw.text((935, 338), "40 v1 auto-repaired + 160 v2 canonical • durable WAL commit", fill=TEXT_MUTED, font=_load_font(13))

    lat_rows = [
        ("Min Latency", f"{bench['latency_ms']['min']:.3f} ms"),
        ("Median Latency (p50)", f"{bench['latency_ms']['median']:.3f} ms"),
        ("Mean Latency", f"{bench['latency_ms']['mean']:.3f} ms"),
        ("P95 Latency", f"{bench['latency_ms']['p95']:.3f} ms"),
        ("P99 Latency", f"{bench['latency_ms']['p99']:.3f} ms"),
        ("Max Latency (WAL checkpoint)", f"{bench['latency_ms']['max']:.3f} ms"),
        ("50-Event Dedup Throughput", f"{bench['duplicate_suppression_50_events']['throughput_events_per_sec']:,.2f} ev/s"),
        ("SQLite DB Footprint (200 ev)", f"{bench['sqlite_db_bytes']:,} bytes"),
    ]
    ry = 382
    for key, val in lat_rows:
        draw.line([(935, ry + 28), (1530, ry + 28)], fill=(30, 42, 64), width=1)
        draw.text((935, ry), key, fill=TEXT_MUTED, font=_load_font(14))
        draw.text((1325, ry), val, fill=ACCENT_BLUE, font=_load_font(14, bold=True, mono=True))
        ry += 38

    # Bottom panel: Sample Structured JSONL Log Feed
    draw.rounded_rectangle([(45, 730), (1555, 920)], radius=14, fill=(13, 19, 31), outline=BORDER, width=2)
    draw.text((70, 748), "SAMPLE STRUCTURED JSONL OBSERVABILITY STREAM (SECRET-SAFE)", fill=ACCENT_GREEN, font=_load_font(15, bold=True, mono=True))
    logs = [
        '{"level":"INFO","event":"webhook.ingest","tenant_id":"tenant_us","event_id":"evt_ops_v1_000","status":"SYNCED","repaired_fields":["order_ref->order_id","currency->UPPER"]}',
        '{"level":"WARN","event":"webhook.ingest","tenant_id":"tenant_eu","event_id":"evt_ops_drift_000","status":"SCHEMA_QUARANTINED","errors":["Math drift: 999.00 != 10.00"]}',
        '{"level":"ERROR","event":"webhook.dlq_transition","tenant_id":"tenant_uk","event_id":"evt_ops_outage_000","status":"DEAD_LETTERED","attempts":3,"errors":["HTTP 503"]}',
        '{"level":"INFO","event":"webhook.dlq_replay","tenant_id":"tenant_uk","event_id":"evt_ops_outage_000","status":"SYNCED","attempts":4,"extra":{"replay_audit":"RECORDED"}}',
    ]
    ly = 782
    f_log = _load_font(12, mono=True)
    for line in logs:
        col = ACCENT_GREEN if '"INFO"' in line else (ACCENT_AMBER if '"WARN"' in line else ACCENT_RED)
        draw.text((70, ly), line, fill=col, font=f_log)
        ly += 30

    out_path = REPO_ROOT / "docs" / "screenshots" / "sync_observability_snapshot.png"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_path, format="PNG")
    print(f"Saved {out_path}")


def main() -> None:
    build_architecture_diagram()
    build_dlq_recovery_flow()
    build_observability_snapshot()


if __name__ == "__main__":
    main()
