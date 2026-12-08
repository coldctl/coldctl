#!/usr/bin/env bash
# One-command local demo. See examples/quickstart/README.md.
#   scripts/demo.sh            archive, verify and query; deletes nothing
#   scripts/demo.sh --delete   also run the opt-in verified deletion
#   scripts/demo.sh down       remove the demo containers and volumes
set -euo pipefail
exec "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/examples/quickstart/demo.sh" "$@"
