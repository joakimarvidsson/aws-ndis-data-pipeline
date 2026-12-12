"""Validate a bounded snapshot of national NDIS aggregates offline."""

import csv
import re
from pathlib import Path
from tempfile import NamedTemporaryFile

HEADER = (
    "RprtDt",
    "StateCd",
    "SrvcDstrctNm",
    "DsbltyGrpNm",
    "AgeBnd",
    "SuppClass",
    "AvgAnlsdCmtdSuppBdgt",
    "ActvPrtcpnt",
)
SAMPLE = Path("data/sample_ndis_data.csv")
OUTPUT = Path("outputs/participants.csv")


def ingest(source: Path, target: Path) -> int:
    """Publish a complete snapshot only when every row passes the sample contract."""
    records: dict[tuple[str, ...], list[str]] = {}
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        if tuple(next(reader, [])) != HEADER:
            raise ValueError("Unexpected columns")
        for row in reader:
            row = [value.strip() for value in row]
            if len(row) != len(HEADER) or not all(row):
                raise ValueError(f"Incomplete record on line {reader.line_num}")
            if row[:3] != ["30SEP2024", "ALL", "ALL"]:
                raise ValueError(
                    f"Unexpected reporting scope on line {reader.line_num}"
                )
            if not re.fullmatch(
                r"(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)\.[0-9]{2}", row[6]
            ):
                raise ValueError(f"Invalid budget on line {reader.line_num}")
            if not re.fullmatch(r"[0-9]+", row[7]):
                raise ValueError(f"Invalid participant count on line {reader.line_num}")
            row[6] = row[6].replace(",", "")
            key = tuple(row[:6])
            if records.setdefault(key, row) != row:
                raise ValueError(f"Conflicting measures on line {reader.line_num}")
    if not records:
        raise ValueError("No records")

    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        "w", dir=target.parent, delete=False, newline="", encoding="utf-8"
    ) as out:
        temp = Path(out.name)
        try:
            writer = csv.writer(out, lineterminator="\n")
            writer.writerow(HEADER)
            writer.writerows(records[key] for key in sorted(records))
            out.close()
            temp.replace(target)
        finally:
            temp.unlink(missing_ok=True)
    return len(records)


if __name__ == "__main__":
    print(f"Published {ingest(SAMPLE, OUTPUT)} rows to {OUTPUT}")
