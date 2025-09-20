#!/usr/bin/env python3
"""Simple AISStream client that subscribes to live AIS updates and prints them."""
import argparse
import asyncio
import json
import math
import os
import re
import sys
from pathlib import Path
from typing import Iterable, List, Optional, Tuple

import websockets

STREAM_URL = "wss://stream.aisstream.io/v0/stream"


Coordinate = Tuple[float, float]
BBox = List[List[float]]


def parse_coordinate(value: str) -> float:
    """Parse a latitude/longitude value in decimal or DMS form."""
    text = value.strip().upper()
    hemisphere = None
    if text and text[-1] in {"N", "S", "E", "W"}:
        hemisphere = text[-1]
        text = text[:-1].strip()

    if any(char in text for char in "°'\""):
        parts = re.split(r"[°'\"\s]+", text)
        parts = [part for part in parts if part]
        if not parts:
            raise ValueError
        degrees = float(parts[0])
        minutes = float(parts[1]) if len(parts) > 1 else 0.0
        seconds = float(parts[2]) if len(parts) > 2 else 0.0
        decimal = abs(degrees) + minutes / 60.0 + seconds / 3600.0
        sign = -1 if degrees < 0 else 1
    else:
        decimal = abs(float(text))
        sign = -1 if text.startswith("-") else 1

    if hemisphere:
        sign = -1 if hemisphere in {"S", "W"} else 1

    return sign * decimal


def parse_center(value: str) -> Coordinate:
    try:
        lat_text, lon_text = value.split(",", 1)
        lat = parse_coordinate(lat_text)
        lon = parse_coordinate(lon_text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            "center must be 'lat,lon' in decimal or DMS format"
        ) from exc

    if not -90.0 <= lat <= 90.0:
        raise argparse.ArgumentTypeError("latitude must be between -90 and 90")
    if not -180.0 <= lon <= 180.0:
        raise argparse.ArgumentTypeError("longitude must be between -180 and 180")
    return lat, lon


def parse_bbox(value: str) -> BBox:
    parts = value.split(",")
    if len(parts) != 4:
        raise argparse.ArgumentTypeError(
            "bounding boxes must be comma-separated lat1,lon1,lat2,lon2"
        )
    try:
        south_lat, west_lon, north_lat, east_lon = (float(part) for part in parts)
        return [[south_lat, west_lon], [north_lat, east_lon]]
    except ValueError as exc:
        raise argparse.ArgumentTypeError("bounding box coordinates must be float") from exc


def parse_multiple(values: Iterable[str]) -> List[BBox]:
    return [parse_bbox(item) for item in values]


def clamp(value: float, minimum: float, maximum: float) -> float:
    return max(minimum, min(maximum, value))


def bbox_from_center(lat: float, lon: float, radius_km: float) -> BBox:
    delta_lat = radius_km / 111.0
    cos_lat = math.cos(math.radians(clamp(lat, -89.9999, 89.9999)))
    cos_lat = max(cos_lat, 1e-6)
    delta_lon = radius_km / (111.0 * cos_lat)
    south = clamp(lat - delta_lat, -90.0, 90.0)
    north = clamp(lat + delta_lat, -90.0, 90.0)
    west = clamp(lon - delta_lon, -180.0, 180.0)
    east = clamp(lon + delta_lon, -180.0, 180.0)
    return [[south, west], [north, east]]


def bbox_to_string(bbox: BBox) -> str:
    (south, west), (north, east) = bbox
    return f"[{south:.5f},{west:.5f}] -> [{north:.5f},{east:.5f}]"


def log(message: str) -> None:
    print(f"[info] {message}", file=sys.stderr)


async def stream(
    api_key: str,
    bounding_boxes: Optional[List[BBox]],
    ship_mmsi: Optional[List[int]],
    ship_imo: Optional[List[int]],
    message_types: Optional[List[str]],
    limit: Optional[int],
    pretty: bool,
    center: Optional[Coordinate],
    radius_km: float,
    expand_km: float,
    max_radius_km: Optional[float],
    message_timeout: float,
    output_path: Optional[Path],
    suppress_stdout: bool,
    flush_output: bool,
) -> None:
    current_boxes: List[BBox] = bounding_boxes[:] if bounding_boxes else []
    current_radius = radius_km

    if not current_boxes and center is not None:
        current_boxes = [bbox_from_center(center[0], center[1], current_radius)]

    if not current_boxes:
        raise ValueError("No bounding boxes specified")

    can_expand = center is not None and expand_km > 0
    timeout = message_timeout if message_timeout > 0 else None
    message_count = 0

    output_file = None
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_file = output_path.open("a", encoding="utf-8")

    try:
        while limit is None or message_count < limit:
            subscribe_payload = {"APIKey": api_key}
            subscribe_payload["BoundingBoxes"] = current_boxes

            if ship_mmsi:
                subscribe_payload["FiltersShipMMSI"] = ship_mmsi
            if ship_imo:
                subscribe_payload["FiltersShipIMO"] = ship_imo
            if message_types:
                subscribe_payload["FilterMessageTypes"] = message_types

            log(
                "subscribing with bounding box(es): "
                + ", ".join(bbox_to_string(b) for b in current_boxes)
            )

            try:
                async with websockets.connect(STREAM_URL, close_timeout=5) as websocket:
                    await websocket.send(json.dumps(subscribe_payload))

                    while limit is None or message_count < limit:
                        try:
                            if timeout is not None:
                                raw = await asyncio.wait_for(
                                    websocket.recv(), timeout=timeout
                                )
                            else:
                                raw = await websocket.recv()
                        except asyncio.TimeoutError:
                            if can_expand:
                                next_radius = current_radius + expand_km
                                if max_radius_km is not None and next_radius > max_radius_km:
                                    log(
                                        f"reached max radius {max_radius_km:.1f} km; remaining at current size"
                                    )
                                    continue

                                current_radius = next_radius
                                current_boxes = [
                                    bbox_from_center(center[0], center[1], current_radius)
                                ]
                                log(
                                    f"no message within {message_timeout:.0f}s; expanding radius to {current_radius:.1f} km"
                                )
                                break
                            else:
                                log(
                                    f"no message within {message_timeout:.0f}s; continuing to listen"
                                )
                                continue
                        except websockets.exceptions.ConnectionClosedError as exc:
                            log(f"connection closed by server: {exc}")
                            break

                        message_count += 1
                        obj = None
                        if pretty or output_file is not None:
                            obj = json.loads(raw)

                        if not suppress_stdout:
                            if pretty:
                                print(json.dumps(obj, indent=2))
                            else:
                                print(raw)

                        if output_file is not None:
                            json.dump(obj if obj is not None else json.loads(raw), output_file)
                            output_file.write("\n")
                            if flush_output:
                                output_file.flush()

                        if limit and message_count >= limit:
                            return

            except websockets.exceptions.InvalidStatusCode as exc:
                raise SystemExit(f"subscription rejected: {exc}")
    finally:
        if output_file is not None:
            output_file.close()


def to_int_list(values: Optional[Iterable[str]]) -> Optional[List[int]]:
    if not values:
        return None
    result: List[int] = []
    for value in values:
        result.append(int(value))
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Connect to AISStream and print live AIS data.")
    parser.add_argument(
        "--api-key",
        default=os.environ.get("AISSTREAM_API_KEY"),
        help="AISStream API key (or set AISSTREAM_API_KEY env var)",
    )
    parser.add_argument(
        "--bbox",
        action="append",
        dest="bounding_boxes",
        type=parse_bbox,
        metavar="lat1,lon1,lat2,lon2",
        help="Bounding box to subscribe to (south-west and north-east corners). Use multiple times for more boxes.",
    )
    parser.add_argument(
        "--mmsi",
        nargs="+",
        dest="ship_mmsi",
        help="Filter to specific MMSI numbers.",
    )
    parser.add_argument(
        "--imo",
        nargs="+",
        dest="ship_imo",
        help="Filter to specific IMO numbers.",
    )
    parser.add_argument(
        "--message-type",
        action="append",
        dest="message_types",
        help="Filter to specific AIS message types (e.g., StandardClassBPositionReport).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        help="Stop after printing N messages.",
    )
    parser.add_argument(
        "--pretty",
        action="store_true",
        help="Pretty-print JSON output.",
    )
    parser.add_argument(
        "--center",
        type=parse_center,
        help="Center point as 'lat,lon' (decimal or DMS). Overrides --bbox when provided.",
    )
    parser.add_argument(
        "--radius-km",
        type=float,
        default=10.0,
        help="Radius in kilometers used with --center (default: 10 km).",
    )
    parser.add_argument(
        "--expand-km",
        type=float,
        default=0.0,
        help="Auto-expand radius by this many km after each timeout (requires --center).",
    )
    parser.add_argument(
        "--max-radius-km",
        type=float,
        help="Optional cap for auto-expanded radius in km.",
    )
    parser.add_argument(
        "--message-timeout",
        type=float,
        default=30.0,
        help="Seconds to wait for a message before applying auto-expansion (0 disables timeout).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="Append each message (JSONL) to this file.",
    )
    parser.add_argument(
        "--no-stdout",
        action="store_true",
        help="Do not print messages to stdout (useful with --output).",
    )
    parser.add_argument(
        "--flush-output",
        action="store_true",
        help="Flush the output file after every message (slower, safer).",
    )

    args = parser.parse_args()

    if not args.api_key:
        print("error: provide --api-key or set AISSTREAM_API_KEY", file=sys.stderr)
        parser.exit(2)

    bounding_boxes: Optional[List[BBox]] = args.bounding_boxes
    center: Optional[Coordinate] = args.center
    output_path: Optional[Path] = args.output.expanduser() if args.output else None

    if not bounding_boxes and center is None and not args.ship_mmsi:
        parser.error("provide at least one --bbox, --center, or --mmsi filter to avoid the global firehose")

    if args.expand_km > 0 and center is None:
        parser.error("--expand-km requires --center to know which point to expand around")

    if args.radius_km <= 0:
        parser.error("--radius-km must be greater than zero")
    if args.expand_km < 0:
        parser.error("--expand-km cannot be negative")
    if args.max_radius_km is not None and args.max_radius_km <= 0:
        parser.error("--max-radius-km must be greater than zero if provided")
    if (
        args.max_radius_km is not None
        and args.expand_km > 0
        and args.max_radius_km < args.radius_km
    ):
        parser.error("--max-radius-km must be >= --radius-km when auto-expanding")
    if args.message_timeout < 0:
        parser.error("--message-timeout must be zero or greater")
    if args.expand_km > 0 and args.message_timeout == 0:
        parser.error("--message-timeout must be > 0 when using --expand-km")

    try:
        asyncio.run(
            stream(
                api_key=args.api_key,
                bounding_boxes=bounding_boxes,
                ship_mmsi=to_int_list(args.ship_mmsi),
                ship_imo=to_int_list(args.ship_imo),
                limit=args.limit,
                pretty=args.pretty,
                center=center,
                radius_km=args.radius_km,
                expand_km=args.expand_km,
                max_radius_km=args.max_radius_km,
                message_timeout=args.message_timeout,
                message_types=args.message_types,
                output_path=output_path,
                suppress_stdout=args.no_stdout,
                flush_output=args.flush_output,
            )
        )
    except websockets.exceptions.WebSocketException as exc:
        print(f"websocket error: {exc}")
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
