#!/usr/bin/env python3
"""Mapper: average ARRIVAL_DELAY per airline (Hadoop Streaming).

Input : flights.csv lines on stdin (header line may appear in the first split)
Output: airline <TAB> delay,1     (one line per completed flight)
Flights with an empty ARRIVAL_DELAY (cancelled / diverted) are skipped.
"""
import csv
import sys

AIRLINE_IDX = 4          # AIRLINE
ARR_DELAY_IDX = 22       # ARRIVAL_DELAY  (verify against the header!)

skipped_empty = 0
skipped_bad = 0

for row in csv.reader(sys.stdin):
    if len(row) <= ARR_DELAY_IDX:
        skipped_bad += 1
        continue
    airline = row[AIRLINE_IDX].strip()
    if airline == "AIRLINE":                 # header line
        continue
    raw = row[ARR_DELAY_IDX].strip()
    if raw == "":                            # no arrival -> not a completed flight
        skipped_empty += 1
        continue
    try:
        delay = int(float(raw))
    except ValueError:
        skipped_bad += 1
        continue
    if not airline:
        skipped_bad += 1
        continue
    print(f"{airline}\t{delay},1")

# Hadoop counters (shown in the job log); stderr never pollutes the data stream
sys.stderr.write(f"reporter:counter:BDA,skipped_empty_delay,{skipped_empty}\n")
sys.stderr.write(f"reporter:counter:BDA,skipped_malformed,{skipped_bad}\n")
