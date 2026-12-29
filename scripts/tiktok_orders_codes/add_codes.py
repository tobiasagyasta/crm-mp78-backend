"""Export outlet TikTok codes and add them to TikTok order report CSVs.

Usage (from the repository root):
    python scripts/tiktok_orders_codes/add_codes.py path/to/Orders.csv
    python scripts/tiktok_orders_codes/add_codes.py path/to/reports_folder

The database is read-only. Original reports are never overwritten.
"""

from __future__ import annotations

import argparse
import csv
from collections import Counter
from difflib import get_close_matches
import os
import re
import sys
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_DIR = Path(__file__).resolve().parent
LIST_PATH = SCRIPT_DIR / "outlet_tiktok_codes.csv"
REVIEW_NAME = "matching_review.csv"
LOCATION_HEADER = "Redemption location"
CODE_HEADER = "TikTok Code"
ALIASES = ("outlet_name_gojek", "outlet_name_grab", "outlet_name_webshop", "outlet_name_qpon")
REVIEW_HEADERS = (
    "report", "redemption_location", "status", "rows", "possible_matches",
    "manual_tiktok_code",
)


def normalize(value: object) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip()).casefold()


def load_outlets(database_url: str) -> list[dict]:
    engine = create_engine(database_url)
    try:
        with engine.connect() as connection:
            return [
                dict(row)
                for row in connection.execute(text("""
                    SELECT id, outlet_code, brand, outlet_name_gojek, outlet_name_grab,
                           outlet_name_webshop, outlet_name_qpon, outlet_code_tiktok_webshop
                    FROM outlets
                    WHERE NULLIF(btrim(outlet_code_tiktok_webshop), '') IS NOT NULL
                    ORDER BY outlet_code, id
                """)).mappings()
            ]
    finally:
        engine.dispose()


def export_list(outlets: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8-sig") as output:
        writer = csv.DictWriter(output, fieldnames=[
            "id", "outlet_code", "brand", *ALIASES, "outlet_code_tiktok_webshop"
        ])
        writer.writeheader()
        writer.writerows(outlets)


def build_lookup(outlets: list[dict]) -> tuple[dict[str, str], set[str]]:
    codes: dict[str, set[str]] = {}
    for outlet in outlets:
        code = str(outlet["outlet_code_tiktok_webshop"]).strip()
        for field in ALIASES:
            name = normalize(outlet[field])
            if name:
                codes.setdefault(name, set()).add(code)
    ambiguous = {name for name, matches in codes.items() if len(matches) != 1}
    return {name: next(iter(matches)) for name, matches in codes.items() if len(matches) == 1}, ambiguous


def build_candidates(outlets: list[dict]) -> dict[str, list[str]]:
    candidates: dict[str, set[str]] = {}
    for outlet in outlets:
        label = f"{outlet['outlet_code']} ({outlet['outlet_code_tiktok_webshop']})"
        for field in ALIASES:
            name = normalize(outlet[field])
            if name:
                candidates.setdefault(name, set()).add(label)
    return {name: sorted(labels) for name, labels in candidates.items()}


def load_manual_matches(path: Path, valid_codes: set[str]) -> dict[str, str]:
    matches: dict[str, str] = {}
    with path.open("r", newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        if not reader.fieldnames or not {"redemption_location", "manual_tiktok_code"} <= set(reader.fieldnames):
            raise ValueError(f"{path}: expected redemption_location and manual_tiktok_code columns")
        for row in reader:
            code = (row["manual_tiktok_code"] or "").strip()
            if not code:
                continue
            name = normalize(row["redemption_location"])
            if not name or code not in valid_codes:
                raise ValueError(f"{path}: invalid outlet code or location in manual mapping: {row!r}")
            if name in matches and matches[name] != code:
                raise ValueError(f"{path}: conflicting manual codes for {row['redemption_location']!r}")
            matches[name] = code
    return matches


def write_review(path: Path, issues: list[dict], candidates: dict[str, list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8-sig") as file:
        writer = csv.DictWriter(file, fieldnames=REVIEW_HEADERS)
        writer.writeheader()
        for issue in issues:
            name = normalize(issue["redemption_location"])
            aliases = (
                [name] if issue["status"] == "ambiguous"
                else get_close_matches(name, candidates.keys(), n=3, cutoff=0.55)
            )
            writer.writerow({
                **issue,
                "possible_matches": "; ".join(
                    f"{alias}: {', '.join(candidates[alias])}" for alias in aliases
                ),
                "manual_tiktok_code": "",
            })


def report_files(source: Path) -> list[Path]:
    if source.is_file():
        if source.suffix.lower() != ".csv":
            raise ValueError(f"Not a CSV file: {source}")
        return [source]
    if source.is_dir():
        files = []
        for path in sorted(source.glob("*.csv")):
            with path.open("r", newline="", encoding="utf-8-sig") as file:
                if any(row and row[0].strip() == "Breakdown" for _, row in zip(range(10), csv.reader(file))):
                    files.append(path)
        return files
    raise FileNotFoundError(f"Report path not found: {source}")


def fill_report(
    source: Path,
    destination: Path,
    lookup: dict[str, str],
    ambiguous: set[str],
    *,
    manual_matches: dict[str, str] | None = None,
    issues: list[dict] | None = None,
) -> dict:
    with source.open("r", newline="", encoding="utf-8-sig") as file:
        rows = list(csv.reader(file))

    header_index = next(
        (index for index, row in enumerate(rows) if row and row[0].strip() == "Breakdown"),
        None,
    )
    if header_index is None:
        raise ValueError(f"{source}: missing Breakdown header")
    header = rows[header_index]
    if LOCATION_HEADER not in header:
        raise ValueError(f"{source}: missing {LOCATION_HEADER!r} column")
    location_index = header.index(LOCATION_HEADER)

    # TikTok exports sometimes include an unnamed final column for the code.
    if header[-1].strip() == "" and len(header) > location_index + 1:
        code_index = len(header) - 1
        header[code_index] = CODE_HEADER
    elif header[-1].strip() in (CODE_HEADER, "Kode WEBSHOP dan Tiktok"):
        code_index = len(header) - 1
    else:
        if CODE_HEADER in header or "Kode WEBSHOP dan Tiktok" in header:
            raise ValueError(f"{source}: code column must be the last column")
        code_index = len(header)
        header.append(CODE_HEADER)

    stats = {"filled": 0, "existing": 0, "unmatched": 0, "ambiguous": 0, "manual": 0}
    unresolved: Counter[tuple[str, str]] = Counter()
    original_names: dict[str, str] = {}
    for row in rows[header_index + 1:]:
        if not row or not any(cell.strip() for cell in row):
            continue
        # Keep summary/metadata rows intact, including TikTok's wide "Total" row.
        if len(row) <= location_index or not row[location_index].strip():
            continue
        if len(row) > code_index + 1 and any(cell.strip() for cell in row[code_index + 1:]):
            raise ValueError(f"{source}: order row has data beyond the TikTok code column")
        if len(row) > code_index + 1:
            del row[code_index + 1:]
        row.extend([""] * (code_index + 1 - len(row)))
        if row[code_index].strip():
            stats["existing"] += 1
            continue
        name = normalize(row[location_index])
        if name in (manual_matches or {}):
            row[code_index] = manual_matches[name]
            stats["manual"] += 1
        elif name in ambiguous:
            stats["ambiguous"] += 1
            unresolved[(name, "ambiguous")] += 1
            original_names.setdefault(name, row[location_index].strip())
        elif name in lookup:
            row[code_index] = lookup[name]
            stats["filled"] += 1
        else:
            stats["unmatched"] += 1
            unresolved[(name, "unmatched")] += 1
            original_names.setdefault(name, row[location_index].strip())

    if issues is not None:
        for (name, status), count in sorted(unresolved.items()):
            issues.append({
                "report": source.name,
                "redemption_location": original_names[name],
                "status": status,
                "rows": count,
            })
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", newline="", encoding="utf-8-sig") as file:
        csv.writer(file).writerows(rows)
    return stats


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", type=Path, help="TikTok orders CSV file or folder of CSV files")
    parser.add_argument("--output-dir", type=Path, default=SCRIPT_DIR / "output")
    parser.add_argument("--list", type=Path, default=LIST_PATH, help="Outlet/code list CSV")
    parser.add_argument(
        "--manual-matches", type=Path,
        help="Edited matching_review.csv with manual_tiktok_code filled in; codes must exist in the database",
    )
    args = parser.parse_args()

    load_dotenv(PROJECT_ROOT / ".env")
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        parser.error("DATABASE_URL is not configured")

    files = report_files(args.reports)
    if not files:
        parser.error("No TikTok order CSV reports with a Breakdown header found")
    outlets = load_outlets(database_url)
    if not outlets:
        parser.error("No outlets with TikTok codes found in the database")
    export_list(outlets, args.list)
    lookup, ambiguous = build_lookup(outlets)
    candidates = build_candidates(outlets)
    manual_matches = (
        load_manual_matches(
            args.manual_matches,
            {str(outlet["outlet_code_tiktok_webshop"]).strip() for outlet in outlets},
        )
        if args.manual_matches else {}
    )
    print(f"Exported {len(outlets)} outlets to {args.list}; {len(ambiguous)} ambiguous names skipped")

    issues: list[dict] = []
    for source in files:
        destination = args.output_dir / f"{source.stem}_with_codes.csv"
        if source.resolve() == destination.resolve():
            raise ValueError("Output path would overwrite input report")
        stats = fill_report(
            source, destination, lookup, ambiguous,
            manual_matches=manual_matches, issues=issues,
        )
        print(f"{source} -> {destination}: " + ", ".join(f"{key}={value}" for key, value in stats.items()))
    review_path = args.output_dir / REVIEW_NAME
    if args.manual_matches and review_path.resolve() == args.manual_matches.resolve():
        # Preserve the user's edits so they can be reused on subsequent runs.
        review_path = args.output_dir / "remaining_matching_review.csv"
    write_review(review_path, issues, candidates)
    print(f"Review {len(issues)} unresolved outlet names in {review_path}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError) as exc:
        print(exc, file=sys.stderr)
        raise SystemExit(1) from exc
