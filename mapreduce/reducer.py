#!/usr/bin/env python3
"""Reducer: final average per airline.

Input : airline <TAB> sum,count   (sorted by airline; from mappers and/or combiner)
Output: airline <TAB> avg_delay <TAB> n_flights
"""
import sys

current = None
total = 0
count = 0


def emit(key, total, count):
    if count > 0:
        print(f"{key}\t{total / count:.2f}\t{count}")


for line in sys.stdin:
    line = line.rstrip("\n")
    if not line:
        continue
    try:
        key, value = line.split("\t", 1)
        s, c = value.split(",")
        s, c = int(s), int(c)
    except ValueError:
        continue
    if key == current:
        total += s
        count += c
    else:
        if current is not None:
            emit(current, total, count)
        current, total, count = key, s, c

if current is not None:                      # flush the last key
    emit(current, total, count)
