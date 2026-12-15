#!/usr/bin/env python3
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    try:
        month, value = line.split("\t")
        value = float(value)

        if month and value == value:
            print(f"{month}\t1\t{value}")

    except (ValueError, IndexError):
        continue
