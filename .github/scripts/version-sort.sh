#!/usr/bin/env bash
# Sorts CDN patch versions from stdin, oldest first, deduplicated.
# PoE2's 1.0 launch reset its CDN numbering from 4.x to 1.x, so for poe2 a
# plain version sort would put every post-launch patch before the 4.x ones.
set -euo pipefail

case "${1:-}" in
  poe2) sed -E 's/^([1-3])\./9\1./' | sort -uV | sed -E 's/^9([1-3])\./\1./' ;;
  poe1) sort -uV ;;
  *) echo "usage: $0 poe1|poe2" >&2; exit 2 ;;
esac
