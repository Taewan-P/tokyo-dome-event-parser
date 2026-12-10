"""
Tokyo Dome Event Parser

Scrapes event data from the Tokyo Dome schedule page and returns
structured data ready for database insertion.
"""

import argparse
from difflib import SequenceMatcher
import json
import re
import subprocess
import sys
import unicodedata
from datetime import date, datetime
from typing import TypedDict
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup

# Constants
SCHEDULE_URL = "https://www.tokyo-dome.co.jp/en/dome/event"
D1_DATABASE_NAME = "tokyo-dome-events"
EVENT_NAME_SIMILARITY_THRESHOLD = 0.80


def normalize_event_name(name: str) -> str:
    """Normalize event name for deduplication comparison.

    Handles:
    - Full-width to half-width character conversion (NFKC normalization)
    - Multiple spaces collapsed to single space
    - Case-insensitive (lowercased)
    - Japanese quotes 「」 to regular quotes ""
    - Trim whitespace

    Args:
        name: Raw event name.

    Returns:
        Normalized event name for comparison.
    """
    # NFKC normalization: converts full-width chars to half-width equivalents
    # e.g., ＜ → <, ＞ → >, full-width space → regular space
    normalized = unicodedata.normalize("NFKC", name)

    # Replace Japanese brackets with regular quotes
    normalized = normalized.replace("「", '"').replace("」", '"')

    # Collapse multiple whitespace to single space and trim
    normalized = re.sub(r"\s+", " ", normalized).strip()

    # Lowercase for case-insensitive comparison
    normalized = normalized.lower()

    return normalized


class Event(TypedDict):
    """Event data structure for database storage."""

    date: str  # YYYY-MM-DD format
    name: str  # Event name
    start_time: str  # HH:MM format


def name_similarity(left: str, right: str) -> float:
    """Calculate similarity ratio between two normalized event names."""
    return SequenceMatcher(None, left, right).ratio()


def is_same_event_name(left: str, right: str) -> bool:
    """Check if two normalized event names should be treated as the same event."""
    return name_similarity(left, right) >= EVENT_NAME_SIMILARITY_THRESHOLD


def prefer_event_name(current: Event, candidate: Event) -> Event:
    """Choose the more descriptive event when two entries represent the same event."""
    current_normalized = normalize_event_name(current["name"])
    candidate_normalized = normalize_event_name(candidate["name"])
    if len(candidate_normalized) > len(current_normalized):
        return candidate
    return current


def fetch_schedule_html(year: int, month: int) -> str:
    """Fetch the official schedule page for one month.

    Returns:
        Raw HTML content of the schedule page.

    Raises:
        requests.RequestException: If the HTTP request fails.
    """
    headers = {
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36"
    }
    response = requests.get(
        SCHEDULE_URL, params={"date": f"{year}-{month:02d}"}, headers=headers, timeout=30
    )
    response.raise_for_status()
    return response.text


def extract_start_time(text: str) -> str | None:
    """Extract start time from event text.

    Handles various formats:
    - 開演 HH:MM (Japanese: performance start)
    - Starts HH:MM or Show starts at HH:MM
    - Start time HH:MM
    - start HH:MM
    - 開始 HH:MM

    Args:
        text: Event description text containing time information.

    Returns:
        Start time in HH:MM format, or None if not found.
    """
    # Pattern to match various start time formats
    # Looks for 開演, 開始, Starts, start followed by time
    patterns = [
        r"開演\s*(\d{1,2}:\d{2})",  # Japanese: 開演 17:00
        r"開始\s*(\d{1,2}:\d{2})",  # Japanese: 開始 17:00
        r"[Ss]tarts?\s+time\s+(\d{1,2}:\d{2})",  # English: Start time 17:00
        r"[Ss]tarts?\s*(?:at\s+)?(\d{1,2}:\d{2})",  # English: Starts 17:00 or starts at 17:00
        r"／開演\s*(\d{1,2}:\d{2})",  # With separator: ／開演 17:00
    ]

    for pattern in patterns:
        match = re.search(pattern, text)
        if match:
            time_str = match.group(1)
            # Ensure HH:MM format (pad hour if needed)
            parts = time_str.split(":")
            return f"{int(parts[0]):02d}:{parts[1]}"

    return None


def parse_events(html: str, year: int, month: int) -> list[Event]:
    """Parse one month of calendar rows and reject an unexpected schedule page."""
    soup = BeautifulSoup(html, "lxml")
    days = soup.select("ul.m-link-event > li.m-link-event__item")
    if not days:
        raise ValueError(f"No Tokyo Dome calendar rows for {year}-{month:02d}")

    events: list[Event] = []
    for row in days:
        date_text = row.select_one(".m-link-event__dateText")
        day_label = date_text.get_text(strip=True) if date_text is not None else ""
        match = re.match(r"(\d{1,2})月(\d{1,2})日", day_label)
        if not match or int(match[1]) != month:
            raise ValueError(f"Unexpected calendar date {day_label!r} for {year}-{month:02d}")
        event_date = date(year, month, int(match[2])).isoformat()

        for card in row.select(".m-link-event__contentItem"):
            title = card.select_one(".m-link-event__titleText")
            name = title.get_text(" ", strip=True) if title is not None else ""
            if not name:
                raise ValueError(f"Missing Tokyo Dome event title for {event_date}")

            time = card.select_one(".m-link-event__time")
            start_time = extract_start_time(time.get_text(" ", strip=True)) if time is not None else None
            events.append(Event(date=event_date, name=name, start_time=start_time or "00:00"))

    return deduplicate_events(events)


def get_next_month(year: int, month: int) -> tuple[int, int]:
    """Get the next month's year and month.

    Args:
        year: Current year.
        month: Current month (1-12).

    Returns:
        Tuple of (year, month) for the next month.
    """
    if month == 12:
        return year + 1, 1
    return year, month + 1


def deduplicate_events(events: list[Event]) -> list[Event]:
    """Deduplicate events by fuzzy name match within the same date+start_time.

    Events are considered duplicates when:
    - date is the same
    - start_time is the same
    - normalized names have high similarity

    Args:
        events: List of Event dictionaries.

    Returns:
        Deduplicated list of Event dictionaries.
    """
    grouped_events: dict[tuple[str, str], list[tuple[Event, str]]] = {}

    for event in events:
        key = (event["date"], event["start_time"])
        normalized_name = normalize_event_name(event["name"])
        candidates = grouped_events.setdefault(key, [])

        match_index = None
        for index, (_, existing_normalized_name) in enumerate(candidates):
            if is_same_event_name(existing_normalized_name, normalized_name):
                match_index = index
                break

        if match_index is None:
            candidates.append((event, normalized_name))
            continue

        existing_event = candidates[match_index][0]
        preferred_event = prefer_event_name(existing_event, event)
        candidates[match_index] = (preferred_event, normalize_event_name(preferred_event["name"]))

    return [event for grouped in grouped_events.values() for event, _ in grouped]


def get_events() -> list[Event]:
    """Fetch and parse this month's and next month's events in Tokyo time."""
    now = datetime.now(ZoneInfo("Asia/Tokyo"))
    months = ((now.year, now.month), get_next_month(now.year, now.month))
    events: list[Event] = []
    for year, month in months:
        events.extend(parse_events(fetch_schedule_html(year, month), year, month))
    return events


def escape_sql_string(value: str) -> str:
    """Escape single quotes in SQL string values.

    Args:
        value: String value to escape.

    Returns:
        Escaped string safe for SQL insertion.
    """
    return value.replace("'", "''")


def generate_upsert_sql(events: list[Event]) -> str:
    """Generate SQL statements for upserting events.

    Uses INSERT OR REPLACE which requires a UNIQUE constraint on (date, name).

    Args:
        events: List of Event dictionaries to upsert.

    Returns:
        SQL statement string for batch upsert.
    """
    if not events:
        return ""

    statements = []
    for event in events:
        date = escape_sql_string(event["date"])
        name = escape_sql_string(event["name"])
        start_time = escape_sql_string(event["start_time"])

        stmt = f"INSERT OR REPLACE INTO events (date, name, start_time) VALUES ('{date}', '{name}', '{start_time}');"
        statements.append(stmt)

    return "\n".join(statements)


def remove_duplicates_from_db() -> bool:
    """Remove duplicate events from the database, keeping the one with the latest start_time.

    Duplicates are defined as rows with the same (date, name).

    Returns:
        True if successful, False otherwise.
    """
    # Delete duplicates, keeping the row with the MAX(rowid) for each (date, name)
    # This keeps the most recently inserted record
    sql = """
    DELETE FROM events
    WHERE rowid NOT IN (
        SELECT MAX(rowid)
        FROM events
        GROUP BY date, name
    );
    """

    try:
        result = subprocess.run(
            ["wrangler", "d1", "execute", D1_DATABASE_NAME, "--command", sql.strip(), "--remote"],
            capture_output=True,
            text=True,
            check=True,
        )
        print("Removed duplicate events from database.")
        return True
    except subprocess.CalledProcessError as e:
        print(f"Warning: Could not remove duplicates: {e.stderr}")
        return False


def ensure_unique_index() -> bool:
    """Ensure the unique index exists on the events table.

    First removes any existing duplicates, then creates the index.

    Returns:
        True if successful, False otherwise.
    """
    # First, remove any existing duplicates so the unique index can be created
    remove_duplicates_from_db()

    sql = "CREATE UNIQUE INDEX IF NOT EXISTS idx_events_date_name ON events(date, name);"

    try:
        result = subprocess.run(
            ["wrangler", "d1", "execute", D1_DATABASE_NAME, "--command", sql, "--remote"],
            capture_output=True,
            text=True,
            check=True,
        )
        return True
    except subprocess.CalledProcessError as e:
        print(f"Warning: Could not create unique index: {e.stderr}")
        return False


def save_events_to_d1(events: list[Event]) -> bool:
    """Save events to Cloudflare D1 database using Wrangler CLI.

    Loads existing rows, merges with incoming rows, fuzzy-deduplicates,
    then rewrites the table once.

    Args:
        events: List of Event dictionaries to save.

    Returns:
        True if successful, False otherwise.
    """
    if not events:
        print("No events to save.")
        return True

    # Ensure the unique index exists
    ensure_unique_index()

    try:
        existing_events = load_events_from_d1()
        merged_events = deduplicate_events(existing_events + events)

        rewrite_sql = "\n".join(
            [
                "DELETE FROM events;",
                generate_upsert_sql(merged_events),
            ]
        )

        run_d1_command(rewrite_sql)
        print(
            "Successfully saved with fuzzy dedup. "
            f"Incoming: {len(events)}, total rows: {len(merged_events)}."
        )
        return True
    except subprocess.CalledProcessError as e:
        print(f"Error saving to D1: {e.stderr}")
        return False
    except json.JSONDecodeError as e:
        print(f"Error parsing D1 JSON response: {e}")
        return False
    except FileNotFoundError:
        print("Error: Wrangler CLI not found. Please install it with: npm install -g wrangler")
        return False


def run_d1_command(sql: str, json_output: bool = False) -> str:
    """Run a SQL command against D1 and return stdout."""
    command = ["wrangler", "d1", "execute", D1_DATABASE_NAME, "--command", sql, "--remote"]
    if json_output:
        command.append("--json")

    result = subprocess.run(
        command,
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def load_events_from_d1() -> list[Event]:
    """Load all events from D1 for one-off fuzzy deduplication."""
    sql = "SELECT date, name, COALESCE(start_time, '00:00') AS start_time FROM events;"
    raw_output = run_d1_command(sql, json_output=True)
    payload = json.loads(raw_output)

    if not isinstance(payload, list):
        return []

    rows: list[Event] = []
    for entry in payload:
        if not isinstance(entry, dict):
            continue
        results = entry.get("results", [])
        if not isinstance(results, list):
            continue
        for row in results:
            if not isinstance(row, dict):
                continue
            date = row.get("date")
            name = row.get("name")
            start_time = row.get("start_time")
            if isinstance(date, str) and isinstance(name, str) and isinstance(start_time, str):
                rows.append(
                    Event(
                        date=date,
                        name=name,
                        start_time=start_time,
                    )
                )

    return rows


def one_off_cleanup_fuzzy_duplicates_in_d1() -> bool:
    """Run one-off fuzzy duplicate cleanup directly on D1."""
    try:
        current_events = load_events_from_d1()
    except subprocess.CalledProcessError as e:
        print(f"Error loading events from D1: {e.stderr}")
        return False
    except json.JSONDecodeError as e:
        print(f"Error parsing D1 JSON response: {e}")
        return False
    except FileNotFoundError:
        print("Error: Wrangler CLI not found. Please install it with: npm install -g wrangler")
        return False

    if not current_events:
        print("No events found in D1. Cleanup not needed.")
        return True

    deduplicated_events = deduplicate_events(current_events)
    removed_count = len(current_events) - len(deduplicated_events)

    if removed_count <= 0:
        print("No fuzzy duplicates found in D1.")
        return True

    rewrite_sql = "\n".join(
        [
            "DELETE FROM events;",
            generate_upsert_sql(deduplicated_events),
        ]
    )

    try:
        run_d1_command(rewrite_sql)
        print(
            "Fuzzy duplicate cleanup completed. "
            f"Removed {removed_count} rows ({len(current_events)} -> {len(deduplicated_events)})."
        )
        return True
    except subprocess.CalledProcessError as e:
        print(f"Error rewriting events table in D1: {e.stderr}")
        return False
    except FileNotFoundError:
        print("Error: Wrangler CLI not found. Please install it with: npm install -g wrangler")
        return False


def main() -> None:
    """Main entry point - fetches and optionally saves events for current and next month."""
    parser = argparse.ArgumentParser(
        description=(
            "Parse Tokyo Dome events (current + next month), optionally save to Cloudflare D1, "
            "and optionally run manual one-off fuzzy cleanup in D1."
        )
    )
    parser.add_argument(
        "--save",
        action="store_true",
        help="Save parsed events to Cloudflare D1 database",
    )
    parser.add_argument(
        "--cleanup-fuzzy",
        action="store_true",
        help="Manual one-off: fuzzy-deduplicate existing D1 rows by date+start_time+similar name",
    )
    args = parser.parse_args()

    if args.cleanup_fuzzy and not args.save:
        print("Running one-off fuzzy cleanup in Cloudflare D1...")
        success = one_off_cleanup_fuzzy_duplicates_in_d1()
        if not success:
            sys.exit(1)
        return

    try:
        events = get_events()
        print(json.dumps(events, ensure_ascii=False, indent=2))
        print(f"\nTotal events found: {len(events)}")

        if args.save:
            print("\nSaving to Cloudflare D1...")
            success = save_events_to_d1(events)
            if not success:
                sys.exit(1)

        if args.cleanup_fuzzy and args.save:
            print("\nSkipping --cleanup-fuzzy: --save already performs fuzzy dedup merge.")

    except requests.RequestException as e:
        print(f"Error fetching schedule: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"Error parsing schedule: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
