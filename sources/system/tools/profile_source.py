"""Profile a source CSV: the measured facts the acceptance criteria rest on.

Block: B32.
Lot: B32-L2.
Competency: B32-C5.

Run on the host, not in the stack:

    python tools/profile_source.py .local_cache/fraudTrain.csv

Prints rows, frauds, cardholders, the exact sum of amounts, the time range, the
label horizon, timestamp ties, cc_num checks, the gap between the two time
columns (in days and as a calendar shift), and the monthly breakdown. Checked
against fraudTest.csv, whose figures were already written in
s1_acceptance.sql: it finds them all.
"""
from __future__ import annotations

import collections
import decimal
import sys

import pandas as pd

__all__ = ["profile"]


def _luhn_valid(number: str) -> bool:
    """The Luhn checksum of a card number written in digits."""
    digits = [int(c) for c in number][::-1]
    total = sum(digits[0::2])
    total += sum(sum(divmod(2 * d, 10)) for d in digits[1::2])
    return total % 10 == 0


def profile(path: str) -> None:
    df = pd.read_csv(path, index_col=0, dtype=str, keep_default_na=False)
    n = len(df)
    print("file", path.replace("\\", "/").split("/")[-1])
    print("rows", n)
    print("empty mandatory cells", int((df == "").sum().sum()))
    print("dup trans_num", int(df.trans_num.duplicated().sum()))

    fraud = df.is_fraud == "1"
    print("is_fraud values", sorted(df.is_fraud.unique()))
    print("frauds", int(fraud.sum()), "rate %.3f %%" % (100 * fraud.mean()))
    print("cardholders", df.cc_num.nunique())

    # Exact, as numeric(12,2) sums it: never through a float.
    total = sum((decimal.Decimal(a) for a in df.amt), decimal.Decimal(0))
    print("sum amt", total)
    amt = df.amt.astype(float)
    print("amt min/max", amt.min(), amt.max(), "nonpositive", int((amt <= 0).sum()))

    ts = pd.to_datetime(df.trans_date_trans_time)
    print("first/last ts", ts.min(), ts.max())
    last_fraud = ts[fraud].max()
    print("last fraud", last_fraud, "rows after", int((ts > last_fraud).sum()))
    usable = ts <= last_fraud
    print("usable horizon rows", int(usable.sum()),
          "frauds", int((fraud & usable).sum()),
          "rate %.3f %%" % (100 * (fraud & usable).sum() / usable.sum()))

    peers = df.groupby([df.cc_num, df.trans_date_trans_time]).trans_num.transform("size")
    print("tie rows", int((peers > 1).sum()))

    print("cc numeric", bool(df.cc_num.str.isdigit().all()),
          "luhn invalid", int((~df.cc_num.map(_luhn_valid)).sum()))
    print("cc lengths", dict(sorted(collections.Counter(df.cc_num.str.len()).items())))

    epoch = pd.to_datetime(df.unix_time.astype("int64"), unit="s")
    print("gap days top", (ts - epoch).dt.days.value_counts().head(3).to_dict())
    shifted = (ts - pd.DateOffset(years=7)) == epoch
    print("gap = 7 calendar years: %.4f %%" % (100 * shifted.mean()))

    for column in ("lat", "long", "merch_lat", "merch_long"):
        limit = 90 if "lat" in column else 180
        print(column, "out of range", int((df[column].astype(float).abs() > limit).sum()))
    pd.to_datetime(df.dob)
    print("dob ok")

    month = ts.dt.to_period("M")
    table = (pd.DataFrame({"m": month, "f": fraud}).groupby("m")
             .agg(rows=("f", "size"), frauds=("f", "sum")))
    print(table.to_string())


if __name__ == "__main__":
    for argument in sys.argv[1:]:
        profile(argument)
