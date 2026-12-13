#!/usr/bin/env python3
"""Convenience wrapper for baking a reusable Frankfurt CubeSandbox v0.8.0 Phase 2 template.

Example:
  python3 scripts/build_frankfurt_template.py \
      --config configs/cubesandbox_frankfurt_formal_t65.yaml \
      --name pause-bench-p2 \
      --with-playwright
"""

from __future__ import annotations

import sys

from pause_bench.cli import main

if __name__ == "__main__":
    if "bake-template" not in sys.argv:
        sys.argv.insert(1, "bake-template")
    main()
