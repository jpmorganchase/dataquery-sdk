"""CSV export for DataQuery time-series and grid-data responses."""

from __future__ import annotations

import csv
import io
from typing import Any, Dict, Iterator, List

from .types.exceptions import DataQueryError


def _to_dict(payload: Any) -> Dict[str, Any]:
    """Normalize a Pydantic response or raw dict into a plain dict."""
    if hasattr(payload, "model_dump"):
        return payload.model_dump(by_alias=True)
    if isinstance(payload, dict):
        return payload
    raise DataQueryError(
        "Cannot export: response payload is not a dict or Pydantic model.",
    )


def export_timeseries_csv(response: Any, output_path: str) -> Dict[str, Any]:
    """Flatten a time-series response into a CSV file (or stdout when path is ``-``)."""
    data = _to_dict(response)
    instruments = data.get("instruments") or []
    if not instruments:
        raise DataQueryError(
            "No instruments found in the response to export.",
        )

    rows: List[Dict[str, Any]] = []
    messages: List[str] = []
    for inst in instruments:
        inst_id = inst.get("instrument-id") or inst.get("instrument_id", "")
        inst_name = inst.get("instrument-name") or inst.get("instrument_name", "")
        group = inst.get("group") or {}
        group_id = group.get("group-id") or group.get("group_id", "")
        group_name = group.get("group-name") or group.get("group_name", "")
        for attr in inst.get("attributes", []) or []:
            attr_id = attr.get("attribute-id") or attr.get("attribute_id", "")
            attr_name = attr.get("attribute-name") or attr.get("attribute_name", "")
            expression = attr.get("expression", "")
            label = attr.get("label", "")
            last_pub = attr.get("last-published") or attr.get("last_published", "")
            if attr.get("message"):
                messages.append(f"{expression or attr_id or inst_id}: {attr['message']}")
            ts = attr.get("time-series") or attr.get("time_series") or []
            for point in ts:
                if isinstance(point, list) and len(point) >= 2:
                    rows.append(
                        {
                            "date": point[0],
                            "value": point[1],
                            "instrument_id": inst_id,
                            "instrument_name": inst_name,
                            "attribute_id": attr_id,
                            "attribute_name": attr_name,
                            "expression": expression,
                            "label": label,
                            "last_published": last_pub,
                            "group_id": group_id,
                            "group_name": group_name,
                        }
                    )

    if not rows:
        detail = f" Server messages: {'; '.join(messages)}" if messages else ""
        raise DataQueryError(
            f"Response contains instruments but no time-series data points.{detail}",
        )

    fieldnames = [
        "date",
        "value",
        "instrument_id",
        "instrument_name",
        "attribute_id",
        "attribute_name",
        "expression",
        "label",
        "last_published",
        "group_id",
        "group_name",
    ]

    if output_path == "-":
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
        return {"path": "stdout", "rows": len(rows), "content": buf.getvalue()}

    try:
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
    except OSError as exc:
        raise DataQueryError(f"Failed to write CSV to {output_path}: {exc}") from exc

    return {"path": output_path, "rows": len(rows)}


def export_grid_csv(response: Any, output_path: str) -> Dict[str, Any]:
    """Flatten a grid-data response into a CSV file (or stdout when path is ``-``).

    The series expression owns the first column. A record field named
    ``expression`` is exported as ``record_expression``, adding _2, _3, etc.
    when needed to avoid overwriting another field.
    """
    data = _to_dict(response)
    series = data.get("series") or []
    if not series:
        raise DataQueryError(
            "No grid series found in the response to export.",
        )

    # Choose one alias across the entire export, including fields first seen in later series.
    columns: Dict[str, None] = {}
    records = []
    for s in series:
        expr = s.get("expr") or s.get("expression", "")
        for record in s.get("records", []) or []:
            if isinstance(record, dict):
                records.append((expr, record))
                for key in record:
                    columns.setdefault(key, None)

    if not records:
        raise DataQueryError(
            "Grid series found but no records to export.",
        )

    alias = "record_expression"
    suffix = 2
    while alias in columns:
        alias = f"record_expression_{suffix}"
        suffix += 1

    fieldnames = ["expression", *(alias if key == "expression" else key for key in columns)]

    def csv_rows() -> Iterator[Dict[str, Any]]:
        for expression, values in records:
            row = values.copy()
            if "expression" in row:
                row[alias] = row["expression"]
            row["expression"] = expression
            yield row

    if output_path == "-":
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(csv_rows())
        return {"path": "stdout", "rows": len(records), "content": buf.getvalue()}

    try:
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(csv_rows())
    except OSError as exc:
        raise DataQueryError(f"Failed to write CSV to {output_path}: {exc}") from exc

    return {"path": output_path, "rows": len(records)}
