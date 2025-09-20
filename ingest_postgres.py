"""Utilities for loading AISStream JSONL exports into the Postgres schema used by
Comminatrix.

Designed for Windows but works cross-platform. Read messages from a JSON Lines
file (one AIS message per line) and upsert vessel records.
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, Iterator, Optional

try:  # Optional, makes .env files work out of the box
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - the dependency is optional
    load_dotenv = None  # type: ignore[assignment]

import psycopg
from psycopg import sql


LOGGER = logging.getLogger("ais.ingest")


SHIP_TYPE_GROUPS = {
    range(20, 30): "wing_in_ground",
    range(30, 40): "fishing",
    range(40, 50): "towing",
    range(50, 60): "pilot",
    range(60, 70): "passenger",
    range(70, 80): "cargo",
    range(80, 90): "tanker",
    range(90, 100): "other",
}

NAV_STATUS = {
    0: "under_way_using_engine",
    1: "at_anchor",
    2: "not_under_command",
    3: "restricted_manoeuvrability",
    4: "constrained_by_draft",
    5: "moored",
    6: "aground",
    7: "engaged_in_fishing",
    8: "under_way_sailing",
    9: "reserved_for_future",
    10: "reserved_for_future",
    11: "power_driven_with_towing",
    12: "power_driven_with_towing_exceeding_200m",
    13: "reserved_for_future",
    14: "ais_sart_active",
    15: "not_defined",
}


@dataclass
class VesselUpsert:
    mmsi: str
    updates: Dict[str, object]


def clean_string(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def vessel_type_from_code(code: Optional[int]) -> str:
    if code is None:
        return "unknown"
    try:
        numeric = int(code)
    except (TypeError, ValueError):
        return "unknown"

    for group, label in SHIP_TYPE_GROUPS.items():
        if numeric in group:
            return label

    if numeric == 30:
        return "fishing"
    if numeric == 35:
        return "towing"
    if numeric == 36:
        return "sailing"
    if numeric == 37:
        return "pleasure"
    return "unknown"


def navigation_status_name(code: Optional[int]) -> Optional[str]:
    if code is None:
        return None
    try:
        return NAV_STATUS[int(code)]
    except (KeyError, ValueError, TypeError):
        return None


def parse_timestamp(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    text = value.strip()
    if text.endswith(" UTC"):
        text = text[:-4]
    if "+" in text:
        base, offset = text.rsplit(" ", 1)
    else:
        base, offset = text, "+0000"

    if "." in base:
        head, frac = base.split(".", 1)
        frac = ''.join(ch for ch in frac if ch.isdigit())
        frac = (frac + "000000")[:6]
        base = f"{head}.{frac}"
    fmt = "%Y-%m-%d %H:%M:%S"
    if "." in base:
        fmt += ".%f"
    fmt += " %z"
    try:
        dt = datetime.strptime(f"{base} {offset}", fmt)
    except ValueError:
        return None
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def parse_number(value: Optional[object], scale: float = 1.0) -> Optional[float]:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    number /= scale
    return number


def parse_heading(value: Optional[int]) -> Optional[float]:
    if value is None:
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if numeric >= 360 or numeric == 511:
        return None
    return numeric


def parse_dimension_length(dimension: Optional[dict]) -> Optional[float]:
    if not dimension:
        return None
    a = parse_number(dimension.get("A")) or 0.0
    b = parse_number(dimension.get("B")) or 0.0
    length = a + b
    return length or None


def build_vessel_static_update(message: dict, metadata: dict) -> VesselUpsert:
    static = message.get("Message", {}).get("ShipStaticData", {})
    mmsi = str(static.get("UserID") or metadata.get("MMSI") or metadata.get("MMSI_String"))
    if not mmsi or mmsi.lower() == "none":
        raise ValueError("Missing MMSI for static data message")

    updates: Dict[str, object] = {
        "name": clean_string(static.get("Name")) or clean_string(metadata.get("ShipName"))
        or f"Vessel {mmsi}",
        "call_sign": clean_string(static.get("CallSign")),
        "destination": clean_string(static.get("Destination")),
        "vessel_type": vessel_type_from_code(static.get("Type")),
        "length": parse_dimension_length(static.get("Dimension")),
        "draft": parse_number(static.get("MaximumStaticDraught")),
    }

    ts = parse_timestamp(metadata.get("time_utc"))
    if ts:
        updates["last_contact"] = ts

    return VesselUpsert(mmsi=mmsi, updates={k: v for k, v in updates.items() if v is not None})


def build_vessel_position_update(message: dict, metadata: dict) -> VesselUpsert:
    payload = message.get("Message", {}).get("PositionReport")
    if payload is None:
        payload = message.get("Message", {}).get("StandardClassBPositionReport")
    if payload is None:
        raise ValueError("Unsupported position payload")

    mmsi = str(payload.get("UserID") or metadata.get("MMSI") or metadata.get("MMSI_String"))
    if not mmsi or mmsi.lower() == "none":
        raise ValueError("Missing MMSI for position report")

    name = clean_string(metadata.get("ShipName")) or f"Vessel {mmsi}"
    updates: Dict[str, object] = {
        "name": name,
        "current_latitude": parse_number(metadata.get("latitude") or payload.get("Latitude")),
        "current_longitude": parse_number(metadata.get("longitude") or payload.get("Longitude")),
        "speed": parse_number(payload.get("Sog")),
        "heading": parse_heading(payload.get("TrueHeading")),
    }

    nav_status = navigation_status_name(payload.get("NavigationalStatus"))
    if nav_status:
        updates["status"] = nav_status

    ts = parse_timestamp(metadata.get("time_utc"))
    if ts:
        updates["last_contact"] = ts

    return VesselUpsert(mmsi=mmsi, updates={k: v for k, v in updates.items() if v is not None})


def build_vessel_static_report_update(message: dict, metadata: dict) -> VesselUpsert:
    static = message.get("Message", {}).get("StaticDataReport")
    report_a = (static or {}).get("ReportA", {})
    report_b = (static or {}).get("ReportB", {})
    user_id = (static or {}).get("UserID")

    mmsi = str(user_id or metadata.get("MMSI") or metadata.get("MMSI_String"))
    if not mmsi or mmsi.lower() == "none":
        raise ValueError("Missing MMSI for static report")

    updates: Dict[str, object] = {
        "name": clean_string(report_a.get("Name")) or clean_string(metadata.get("ShipName")) or f"Vessel {mmsi}",
        "call_sign": clean_string(report_b.get("CallSign")),
    }

    ts = parse_timestamp(metadata.get("time_utc"))
    if ts:
        updates["last_contact"] = ts

    return VesselUpsert(mmsi=mmsi, updates={k: v for k, v in updates.items() if v is not None})


def build_vessel_update(message: dict) -> Optional[VesselUpsert]:
    message_type = message.get("MessageType")
    metadata = message.get("MetaData", {})

    try:
        if message_type == "ShipStaticData":
            return build_vessel_static_update(message, metadata)
        if message_type == "PositionReport" or message_type == "StandardClassBPositionReport":
            return build_vessel_position_update(message, metadata)
        if message_type == "StaticDataReport":
            return build_vessel_static_report_update(message, metadata)
        return None
    except ValueError as exc:
        LOGGER.debug("Skipping message without MMSI: %s", exc)
        return None


def load_messages(path: Path) -> Iterator[dict]:
    with path.open("r", encoding="utf-8") as fd:
        for line_number, line in enumerate(fd, start=1):
            text = line.strip()
            if not text:
                continue
            try:
                yield json.loads(text)
            except json.JSONDecodeError as exc:
                LOGGER.warning("Line %s: invalid JSON (%s)", line_number, exc)


def ensure_connection(args: argparse.Namespace) -> psycopg.Connection:
    if args.dsn:
        LOGGER.info("Connecting using DSN")
        return psycopg.connect(args.dsn)
    LOGGER.info("Connecting using discrete parameters")
    return psycopg.connect(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        dbname=args.dbname,
        sslmode=args.sslmode,
    )


def upsert_vessel(conn: psycopg.Connection, payload: VesselUpsert) -> str:
    if not payload.updates:
        return "skipped"

    updates = payload.updates.copy()

    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT id FROM public.vessels WHERE mmsi = %s"),
            (payload.mmsi,),
        )
        row = cur.fetchone()
        if row:
            assignments = []
            values = []
            for column, value in updates.items():
                assignments.append(sql.SQL("{} = %s").format(sql.Identifier(column)))
                values.append(value)
            if not assignments:
                return "skipped"
            assignments.append(sql.SQL("updated_at = now()"))
            query = sql.SQL("UPDATE public.vessels SET {} WHERE mmsi = %s").format(
                sql.SQL(", ").join(assignments)
            )
            cur.execute(query, (*values, payload.mmsi))
            return "updated"

        insert_values = updates.copy()
        insert_values.setdefault("name", f"Vessel {payload.mmsi}")
        insert_values.setdefault("vessel_type", "unknown")
        insert_values.setdefault("status", "normal")

        columns = ["mmsi", *insert_values.keys()]
        values = [payload.mmsi, *insert_values.values()]
        column_sql = sql.SQL(", ").join(sql.Identifier(col) for col in columns)
        placeholders = sql.SQL(", ").join(sql.Placeholder() for _ in columns)
        insert_sql = sql.SQL(
            "INSERT INTO public.vessels ({}) VALUES ({})"
        ).format(column_sql, placeholders)
        cur.execute(insert_sql, values)
        return "inserted"


def ingest(path: Path, conn: psycopg.Connection, batch_size: int) -> None:
    metrics = {"processed": 0, "inserted": 0, "updated": 0, "skipped": 0}
    pending = 0

    for message in load_messages(path):
        metrics["processed"] += 1
        vessel_update = build_vessel_update(message)
        if vessel_update is None:
            metrics["skipped"] += 1
            continue
        outcome = upsert_vessel(conn, vessel_update)
        metrics[outcome] += 1
        pending += 1
        if pending >= batch_size:
            conn.commit()
            pending = 0

    if pending:
        conn.commit()

    LOGGER.info(
        "Processed %(processed)s messages (inserted=%(inserted)s, updated=%(updated)s, skipped=%(skipped)s)",
        metrics,
    )


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Load AIS JSONL exports into Postgres")
    parser.add_argument(
        "--input",
        type=Path,
        required=True,
        help="Path to the AIS JSONL file exported by stream_ais.py",
    )
    parser.add_argument(
        "--dsn",
        help="Postgres DSN string (overrides discrete connection arguments)",
    )
    parser.add_argument("--host", default=os.environ.get("PGHOST", "localhost"))
    parser.add_argument("--port", default=os.environ.get("PGPORT", "5432"))
    parser.add_argument("--db", dest="dbname", default=os.environ.get("PGDATABASE"))
    parser.add_argument("--user", default=os.environ.get("PGUSER"))
    parser.add_argument("--password", default=os.environ.get("PGPASSWORD"))
    parser.add_argument("--sslmode", default=os.environ.get("PGSSLMODE", "prefer"))
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Commit after processing this many records (default: 500)",
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("LOG_LEVEL", "INFO"),
        help="Python logging level (default: INFO)",
    )
    return parser


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=level.upper(),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


def main(argv: Optional[Iterable[str]] = None) -> None:
    parser = build_argument_parser()
    args = parser.parse_args(argv)

    if load_dotenv is not None:
        load_dotenv()  # only loads if python-dotenv is installed

    configure_logging(args.log_level)
    LOGGER.info("Starting AIS ingestion")

    input_path = args.input
    if not input_path.exists():
        parser.error(f"Input file not found: {input_path}")

    conn = ensure_connection(args)
    try:
        ingest(input_path, conn, args.batch_size)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
