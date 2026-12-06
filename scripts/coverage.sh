#!/usr/bin/env bash
# ringfire — line coverage gate for production Rust source
# Copyright (c) 2026 Alexander Panasenko
# Contact: alex@prod.codes
# Author: https://prod.codes/about/
# Project: https://github.com/alex09x/ringfire
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Measure production Rust source, including CLI and FFI. Test bodies live under tests/.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p target/coverage
mitts llvm-cov --all-features --tests --locked --no-fail-fast \
  --ignore-filename-regex '(^|/)(tests|examples|benches)/' \
  --fail-under-lines 98 --json --summary-only --output-path target/coverage/coverage.json \
  -- --test-threads=1
python3 - target/coverage/coverage.json <<'EOF'
import json, sys
totals = json.load(open(sys.argv[1]))["data"][0]["totals"]
for kind in ("lines", "functions", "regions"):
    t = totals[kind]
    print(f"{kind}: {t['covered']} / {t['count']} ({t['percent']:.2f}%)")
EOF
