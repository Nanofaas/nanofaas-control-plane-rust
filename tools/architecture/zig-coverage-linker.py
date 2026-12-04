#!/usr/bin/env python3
"""Translate rustc's GNU -u option for Zig cc; opt-in developer-tool shim."""
import os
import sys

args = iter(sys.argv[1:])
translated = []
for arg in args:
    if arg == "-u":
        try:
            translated.append("-Wl,-u," + next(args))
        except StopIteration:
            sys.exit("missing symbol after -u")
    else:
        translated.append(arg)
linker = os.environ.get("NANOFAAS_COVERAGE_LINKER", "cc")
os.execvp(linker, [linker, *translated])
