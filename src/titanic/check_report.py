"""Independently compare a completed Airflow report with the input CSV."""
import csv
import sys
from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path


def check(output):
    groups = defaultdict(list)
    with Path(__file__).with_name("data").joinpath("titanic.csv").open() as source:
        for row in csv.DictReader(source):
            groups[row["Pclass"], row["Sex"]].append(int(row["Survived"]))

    report, = (output / "survival").glob("part-*.csv")
    with report.open() as source:
        for row in csv.DictReader(source):
            key = row["Pclass"], row["Sex"]
            values = groups.pop(key)
            rate = Decimal(100 * sum(values)) / len(values)
            expected = len(values), sum(values), rate.quantize(Decimal(".01"), ROUND_HALF_UP)
            actual = int(row["passengers"]), int(row["survivors"]), Decimal(row["survival_pct"])
            if actual != expected:
                raise ValueError(f"{key} expected {expected}, got {actual}")
    if groups:
        raise ValueError(f"Missing groups {list(groups)}")
    print(f"All report groups match the source CSV in {report}")


if __name__ == "__main__":
    check(Path(sys.argv[1]))
