#!/usr/bin/env python3
"""Combiner: partial aggregation on the map side.

Input : airline <TAB> sum,count   (sorted by airline within one map task)
Output: airline <TAB> sum,count   (SAME format as the mapper output, so the
                                   reducer works whether or not Hadoop runs it)
We add sums and counts; we never average here (averages of averages are wrong).
"""
import sys

current = None
total = 0
count = 0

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
            print(f"{current}\t{total},{count}")
        current, total, count = key, s, c

if current is not None:                      # flush the last key
    print(f"{current}\t{total},{count}")
