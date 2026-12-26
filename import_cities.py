"""Import the Cities CSV through the city's HTTP upsert endpoint."""

import csv
import json
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


PROJECT_ROOT = Path(__file__).resolve().parent
CSV_PATH = PROJECT_ROOT / "data" / "Cities" / "CountryCode-City.csv"
API_URL = "http://127.0.0.1:8000"
REQUIRED_COLUMNS = {"city", "countyCode"}


def import_cities(csv_path: Path, api_url: str) -> tuple[int, int]:
    if not csv_path.is_file():
        raise FileNotFoundError(f"CSV file does not exist: {csv_path}")

    succeeded = 0
    failed = 0

    with csv_path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        
        endpoint = f"{api_url.rstrip('/')}/cities"
        for row_number, row in enumerate(reader, start=2):
            city = (row.get("city") or "").strip()
            code = (row.get("countyCode") or "").strip()

            if not city or not code:
                print(
                    f"CSV row {row_number}: city or countyCode is empty; skipped",
                    file=sys.stderr,
                )
                failed += 1
                continue

            body = json.dumps(
                {"city": city, "countyCode": code},
                ensure_ascii=False,
            ).encode("utf-8")
            request = Request(
                endpoint,
                data=body,
                headers={"Content-Type": "application/json"},
                method="PUT",
            )

            try:
                with urlopen(request, timeout=10.0) as response:
                    response.read()
            except HTTPError as exc:
                response_body = exc.read().decode("utf-8", errors="replace")
                print(
                    f"CSV row {row_number} ({city}): API returned "
                    f"HTTP {exc.code}: {response_body}",
                    file=sys.stderr,
                )
                failed += 1
                continue
            except URLError as exc:
                raise RuntimeError(
                    f"Could not reach the API at CSV row {row_number}: {exc}"
                ) from exc

            succeeded += 1

    return succeeded, failed


def main() -> int:
    try:
        succeeded, failed = import_cities(CSV_PATH, API_URL)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"Import failed: {exc}", file=sys.stderr)
        return 1

    print(f"Import finished: {succeeded} succeeded, {failed} failed.")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
