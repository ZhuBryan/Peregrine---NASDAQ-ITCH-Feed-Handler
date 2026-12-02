#!/usr/bin/env python3
"""Counts the messages in an ITCH file (2-byte big-endian length, then the message)."""
import sys

data = open(sys.argv[1], "rb").read()
off = count = 0
while off + 2 <= len(data):
    length = int.from_bytes(data[off:off + 2], "big")
    if off + 2 + length > len(data):
        break
    count += 1
    off += 2 + length
print(count)
