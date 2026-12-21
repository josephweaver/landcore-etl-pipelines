#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")"
uv sync --frozen --python 3.12.14
