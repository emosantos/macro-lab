#!/usr/bin/env python3
"""Thin wrapper so the source check can run without installing the package."""

from __future__ import annotations

import sys

from macro_lab.cli import main

if __name__ == "__main__":
    sys.exit(main(["verify-sources", *sys.argv[1:]]))
