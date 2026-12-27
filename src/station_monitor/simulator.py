import asyncio
import json
import random
import re
from collections import Counter
from urllib.parse import parse_qs

from .config import Scenario

CURSOR = re.compile(r"p:[1-9][0-9]{0,8}")


class Simulator:
    def __init__(self, scenario: Scenario, sleep=asyncio.sleep):
        self.scenario = scenario
        self.sleep = sleep
        self.pages = {name: self.make_pages(name) for name in scenario.stations}
        self.calls = Counter()
        self.active = 0
        self.peak_active = 0

    def make_pages(self, station: str) -> list[list[dict]]:
        source = self.scenario.source
        rng = random.Random(f"{source['seed']}:{station}")
        rows = []
        missing = source.get("missing_slots", {}).get(station, [])
        row_faults = source.get("row_faults", {}).get(station, {})
        for index, timestamp in enumerate(self.scenario.slots(station)):
            row = {
                "timestamp": timestamp,
                "temperature_c": round(rng.uniform(-8, 20), 2),
                "rainfall_mm": round(rng.uniform(0, 3), 2),
            }
            match row_faults.get(str(index)):
                case "missing_field":
                    del row["temperature_c"]
                case "bad_measurement":
                    row["rainfall_mm"] = -1
                case "bad_timestamp":
                    row["timestamp"] = "2025-02-30T12:00:00Z"
            if index not in missing:
                rows.append(row)

        size = source["page_size"]
        pages = [rows[i : i + size] for i in range(0, len(rows), size)] or [[]]
        if station == source.get("duplicate_page_station"):
            pages.insert(1, pages[0][:])
        if station == source.get("overlap_station") and len(pages) > 1:
            pages[1] = pages[0][-1:] + pages[1]
        return pages

    async def response(self, station: str, cursor: str) -> tuple[int, object, list]:
        if station not in self.pages:
            return 404, {"error": "unknown station"}, []
        if cursor and not CURSOR.fullmatch(cursor):
            return 400, {"error": "invalid cursor"}, []
        index = int(cursor[2:]) if cursor else 0
        pages = self.pages[station]
        if index >= len(pages):
            return 400, {"error": "cursor outside feed"}, []

        self.calls[station, index] += 1
        source = self.scenario.source
        fault = source.get("faults", {}).get(station, {}).get(str(index))
        if isinstance(fault, list):
            offset = self.calls[station, index] - 1
            fault = fault[offset] if offset < len(fault) else None

        await self.sleep(source.get("base_delay_seconds", 0))
        match fault:
            case "delayed":
                await self.sleep(self.scenario.policy.request_timeout_seconds * 2)
            case "unavailable":
                return 503, {"error": "temporarily unavailable"}, []
            case "rate_limited":
                return 429, {"error": "rate limited"}, [(b"retry-after", b"1")]
            case "malformed":
                return 200, b"{", []
            case "not_found":
                return 404, {"error": "station unavailable permanently"}, []

        next_cursor = f"p:{index + 1}" if index + 1 < len(pages) else None
        if fault == "invalid_cursor":
            next_cursor = "broken"
        if fault == "loop":
            next_cursor = cursor or "p:1"
        return 200, {"observations": pages[index], "next_cursor": next_cursor}, []

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            raise RuntimeError("simulator only supports HTTP")
        prefix = "/stations/"
        path = scope["path"]
        self.active += 1
        self.peak_active = max(self.active, self.peak_active)
        try:
            if scope["method"] != "GET" or not path.startswith(prefix):
                status, payload, headers = 404, {"error": "unknown endpoint"}, []
            else:
                cursor = parse_qs(scope["query_string"].decode()).get("cursor", [""])[0]
                status, payload, headers = await self.response(path[len(prefix) :], cursor)
            content = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": status,
                    "headers": [(b"content-type", b"application/json"), *headers],
                }
            )
            await send({"type": "http.response.body", "body": content})
        finally:
            self.active -= 1


def serve(scenario: Scenario, port: int) -> None:
    import uvicorn

    uvicorn.run(Simulator(scenario), host="127.0.0.1", port=port, lifespan="off")
