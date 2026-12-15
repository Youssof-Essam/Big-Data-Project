#!/usr/bin/env python3
import sys

current_month = None
total_count = 0
total_sum = 0.0


def emit(month, count, total):
    average = total / count if count else 0
    print(f"{month}\t{count}\t{total:.6f}\t{average:.6f}")


for line in sys.stdin:
    parts = line.strip().split("\t")

    if len(parts) != 3:
        continue

    month, count, total = parts

    try:
        count = int(count)
        total = float(total)
    except ValueError:
        continue

    if current_month == month:
        total_count += count
        total_sum += total
    else:
        if current_month is not None:
            emit(current_month, total_count, total_sum)

        current_month = month
        total_count = count
        total_sum = total

if current_month is not None:
    emit(current_month, total_count, total_sum)
