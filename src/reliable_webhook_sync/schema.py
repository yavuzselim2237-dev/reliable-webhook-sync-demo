"""Versioned v1/v2 order webhook schema validation and deterministic Decimal normalization."""
from __future__ import annotations

from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import math
from typing import Any

VALID_CURRENCIES = frozenset({"EUR", "USD", "GBP"})
VALID_EVENT_TYPES = frozenset({"order.created", "order.updated", "order.cancelled"})
SUPPORTED_SCHEMA_VERSIONS = frozenset({"1.0", "2.0"})
MAX_IDENTIFIER_LENGTH = 128


def _q2(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _to_decimal(raw: Any, field_name: str, *, strict_positive: bool = False) -> Decimal:
    if isinstance(raw, bool) or not isinstance(raw, (int, float, Decimal, str)):
        raise ValueError(f"{field_name} must be numeric")
    if isinstance(raw, float) and not math.isfinite(raw):
        raise ValueError(f"{field_name} must be finite")
    text = str(raw).strip()
    if not text:
        raise ValueError(f"{field_name} cannot be empty")
    try:
        dec = Decimal(text)
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"{field_name} is not a valid decimal") from exc
    if not dec.is_finite():
        raise ValueError(f"{field_name} must be finite")
    if strict_positive and dec <= Decimal("0"):
        raise ValueError(f"{field_name} must be > 0")
    if not strict_positive and dec < Decimal("0"):
        raise ValueError(f"{field_name} must be >= 0")
    return _q2(dec)


def normalize_and_validate_order_payload(
    payload: Any,
) -> tuple[dict[str, Any] | None, list[str], list[str]]:
    """
    Validate incoming v1/v2 commerce order webhook payloads and normalize into canonical v2.0.

    Benign v1 -> v2 auto-repairs recorded in `repaired_fields`:
      - `order_ref` -> `order_id`
      - `order_total_cents` (int >= 0) -> `total_amount` (Decimal string with 2dp)
      - lowercase currency (e.g. `eur`) -> uppercase (`EUR`)

    Breaking schema drift (unsupported schema version, unsupported currency, missing or
    invalid line items, negative values, or arithmetic mismatch > 0.01) returns `(None, repaired, errors)`
    so the engine quarantines the payload without writing corrupt data downstream.
    """
    if not isinstance(payload, dict):
        return None, [], ["Payload must be a JSON object"]

    repaired: list[str] = []
    errors: list[str] = []

    raw_version = payload.get("schema_version")
    schema_version = "2.0" if raw_version is None else str(raw_version).strip()
    if schema_version not in SUPPORTED_SCHEMA_VERSIONS:
        errors.append(f"Unsupported schema_version '{schema_version}'")

    event_type = str(payload.get("event_type") or "").strip()
    if event_type not in VALID_EVENT_TYPES:
        errors.append(f"Unsupported event_type '{event_type}'")

    # Benign v1 -> v2 field alias repair: order_ref -> order_id
    order_id = payload.get("order_id")
    if (order_id is None or (isinstance(order_id, str) and not order_id.strip())) and payload.get("order_ref"):
        if isinstance(payload["order_ref"], str):
            order_id = payload["order_ref"].strip()
            repaired.append("order_ref->order_id")
        else:
            errors.append("order_ref must be a string")
    elif isinstance(order_id, str):
        order_id = order_id.strip()

    if not order_id or not isinstance(order_id, str):
        errors.append("Missing required order_id")
    elif len(order_id) > MAX_IDENTIFIER_LENGTH:
        errors.append(f"order_id exceeds maximum length of {MAX_IDENTIFIER_LENGTH}")

    raw_curr = str(payload.get("currency") or "").strip()
    currency = raw_curr.upper()
    if raw_curr and raw_curr != currency:
        repaired.append("currency->UPPER")
    if currency not in VALID_CURRENCIES:
        errors.append(f"Unsupported currency '{currency}'")

    total_amount: Decimal | None = None
    if "total_amount" in payload and payload["total_amount"] is not None:
        try:
            total_amount = _to_decimal(payload["total_amount"], "total_amount", strict_positive=False)
        except ValueError as exc:
            errors.append(str(exc))
    elif "order_total_cents" in payload and payload["order_total_cents"] is not None:
        cents = payload["order_total_cents"]
        if isinstance(cents, bool) or not isinstance(cents, int) or cents < 0:
            errors.append("order_total_cents must be a non-negative integer")
        else:
            total_amount = _q2(Decimal(cents) / Decimal("100"))
            repaired.append("order_total_cents->total_amount")
    else:
        errors.append("Missing total_amount")

    raw_items = payload.get("line_items")
    norm_items: list[dict[str, Any]] = []
    items_sum = Decimal("0.00")
    if not isinstance(raw_items, list) or len(raw_items) == 0:
        errors.append("line_items must be a non-empty array")
    else:
        for idx, item in enumerate(raw_items):
            if not isinstance(item, dict):
                errors.append(f"line_items[{idx}] must be an object")
                continue
            sku = str(item.get("sku") or "").strip()
            if not sku:
                errors.append(f"line_items[{idx}].sku required")
            qty = item.get("qty")
            if isinstance(qty, bool) or not isinstance(qty, int) or qty <= 0:
                errors.append(f"line_items[{idx}].qty must be a positive integer")
                continue
            try:
                unit_price = _to_decimal(item.get("unit_price"), f"line_items[{idx}].unit_price")
                line_total = _q2(Decimal(qty) * unit_price)
                items_sum += line_total
                norm_items.append(
                    {
                        "sku": sku,
                        "qty": qty,
                        "unit_price": str(unit_price),
                        "line_total": str(line_total),
                    }
                )
            except ValueError as exc:
                errors.append(str(exc))

    if total_amount is not None and norm_items and not errors:
        if abs(total_amount - items_sum) > Decimal("0.01"):
            errors.append(
                f"Schema/math drift: total_amount ({total_amount}) != line_items sum ({items_sum})"
            )

    if errors:
        return None, repaired, errors

    assert total_amount is not None
    normalized = {
        "schema_version": "2.0",
        "source_schema_version": schema_version,
        "event_type": event_type,
        "order_id": order_id,
        "currency": currency,
        "total_amount": str(total_amount),
        "line_items": norm_items,
        "repaired_fields": repaired,
    }
    return normalized, repaired, []
