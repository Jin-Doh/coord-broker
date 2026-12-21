#!/usr/bin/env bash
set -euo pipefail

PLUGIN_DIR="${HOME}/.gemini/config/plugins/coord-broker"
BIN_LINK="${HOME}/.local/bin/coord-broker"
DATA_DIR="${HOME}/.local/state/coord-broker"
PURGE_DATA=0

for arg in "$@"; do
  case "$arg" in
    --purge-data) PURGE_DATA=1 ;;
    -h|--help)
      echo "Usage: uninstall.sh [--purge-data]"
      exit 0
      ;;
  esac
done

if [[ -L "${BIN_LINK}" ]]; then
  target="$(readlink "${BIN_LINK}" || true)"
  if [[ "${target}" == "${PLUGIN_DIR}/bin/coord-broker" ]]; then
    rm -f "${BIN_LINK}"
    echo "Removed symlink: ${BIN_LINK}"
  fi
fi

if [[ -d "${PLUGIN_DIR}" ]]; then
  rm -rf "${PLUGIN_DIR}"
  echo "Removed plugin directory: ${PLUGIN_DIR}"
else
  echo "Plugin directory not found: ${PLUGIN_DIR}"
fi

if [[ "${PURGE_DATA}" -eq 1 && -d "${DATA_DIR}" ]]; then
  rm -rf "${DATA_DIR}"
  echo "Removed data directory: ${DATA_DIR}"
fi
