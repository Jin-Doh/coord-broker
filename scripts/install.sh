#!/usr/bin/env bash
set -euo pipefail

REPO="Jin-Doh/coord-broker"
PLUGIN_DIR="${HOME}/.gemini/config/plugins/coord-broker"
BIN_LINK="${HOME}/.local/bin/coord-broker"
FROM_LOCAL=""
SOURCE_BUILD=0
NO_SYMLINK=0
VERSION="latest"

usage() {
  cat <<'EOF'
Install coord-broker as an Antigravity plugin.

Usage:
  install.sh [--version v0.1.0] [--source] [--from-local DIR] [--no-symlink] [--plugin-dir DIR]

Options:
  --version TAG      Install a specific release tag (default: latest)
  --source           Build from source by cloning the GitHub repository
  --from-local DIR   Build and install from a local checkout directory
  --no-symlink       Do not create ~/.local/bin/coord-broker symlink
  --plugin-dir DIR   Override destination plugin directory
  -h, --help         Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version)
      VERSION="${2:?--version requires a value}"
      shift 2
      ;;
    --source)
      SOURCE_BUILD=1
      shift
      ;;
    --from-local)
      FROM_LOCAL="${2:?--from-local requires a directory}"
      shift 2
      ;;
    --no-symlink)
      NO_SYMLINK=1
      shift
      ;;
    --plugin-dir)
      PLUGIN_DIR="${2:?--plugin-dir requires a value}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

detect_os() {
  case "$(uname -s)" in
    Darwin) echo "darwin" ;;
    Linux) echo "linux" ;;
    *) echo "Unsupported OS: $(uname -s)" >&2; exit 1 ;;
  esac
}

detect_arch() {
  case "$(uname -m)" in
    arm64|aarch64) echo "arm64" ;;
    x86_64|amd64) echo "amd64" ;;
    *) echo "Unsupported architecture: $(uname -m)" >&2; exit 1 ;;
  esac
}

verify_sha256() {
  local file="$1"
  local checksums="$2"
  local expected
  expected="$(grep "  $(basename "${file}")$" "${checksums}" | awk '{print $1}')"
  if [[ -z "${expected}" ]]; then
    echo "Checksum entry not found for $(basename "${file}")" >&2
    return 1
  fi
  local actual=""
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "${file}" | awk '{print $1}')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "${file}" | awk '{print $1}')"
  else
    echo "Warning: neither sha256sum nor shasum found; skipping checksum verification." >&2
    return 0
  fi
  if [[ "${actual}" != "${expected}" ]]; then
    echo "Checksum mismatch! expected=${expected} actual=${actual}" >&2
    return 1
  fi
}

install_from_source_dir() {
  local src_dir="$1"
  if ! command -v go >/dev/null 2>&1; then
    echo "Error: Go is required to build from source." >&2
    exit 1
  fi
  if command -v npm >/dev/null 2>&1 && [[ -f "${src_dir}/ui/package.json" ]]; then
    echo "Building MCP App UI bundle..."
    (cd "${src_dir}/ui" && (npm ci --silent 2>/dev/null || npm install --silent) && npm run build)
  fi
  local tmp_stage
  tmp_stage="$(mktemp -d)"
  trap 'rm -rf "${tmp_stage}"' EXIT

  mkdir -p "${tmp_stage}/bin"
  echo "Building coord-broker Go binary..."
  (cd "${src_dir}" && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "${tmp_stage}/bin/coord-broker" ./cmd/coord-broker)
  cp -R "${src_dir}/plugin/." "${tmp_stage}/"
  chmod +x "${tmp_stage}/bin/coord-broker"

  rm -rf "${PLUGIN_DIR}"
  mkdir -p "$(dirname "${PLUGIN_DIR}")"
  mv "${tmp_stage}" "${PLUGIN_DIR}"
  trap - EXIT
}

OS="$(detect_os)"
ARCH="$(detect_arch)"

if [[ -n "${FROM_LOCAL}" ]]; then
  echo "Installing coord-broker plugin from local source: ${FROM_LOCAL}"
  install_from_source_dir "${FROM_LOCAL}"
elif [[ "${SOURCE_BUILD}" -eq 1 ]]; then
  if ! command -v git >/dev/null 2>&1; then
    echo "Error: git is required for --source install." >&2
    exit 1
  fi
  CLONE_DIR="$(mktemp -d)"
  trap 'rm -rf "${CLONE_DIR}"' EXIT
  echo "Cloning https://github.com/${REPO}.git..."
  git clone --depth 1 "https://github.com/${REPO}.git" "${CLONE_DIR}/repo"
  install_from_source_dir "${CLONE_DIR}/repo"
  rm -rf "${CLONE_DIR}"
  trap - EXIT
else
  ARCHIVE="coord-broker_${OS}_${ARCH}.tar.gz"
  if [[ "${VERSION}" == "latest" ]]; then
    BASE_URL="https://github.com/${REPO}/releases/latest/download"
  else
    BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
  fi
  TMP_DL="$(mktemp -d)"
  trap 'rm -rf "${TMP_DL}"' EXIT
  echo "Downloading ${ARCHIVE} (${VERSION})..."
  if curl -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMP_DL}/${ARCHIVE}" && \
     curl -fsSL "${BASE_URL}/checksums.txt" -o "${TMP_DL}/checksums.txt"; then
    verify_sha256 "${TMP_DL}/${ARCHIVE}" "${TMP_DL}/checksums.txt"
    mkdir -p "${TMP_DL}/extract"
    tar -xzf "${TMP_DL}/${ARCHIVE}" -C "${TMP_DL}/extract"
    rm -rf "${PLUGIN_DIR}"
    mkdir -p "$(dirname "${PLUGIN_DIR}")"
    mv "${TMP_DL}/extract" "${PLUGIN_DIR}"
    chmod +x "${PLUGIN_DIR}/bin/coord-broker"
    rm -rf "${TMP_DL}"
    trap - EXIT
  else
    echo "Prebuilt release download unavailable; falling back to source build..."
    rm -rf "${TMP_DL}"
    trap - EXIT
    CLONE_DIR="$(mktemp -d)"
    trap 'rm -rf "${CLONE_DIR}"' EXIT
    git clone --depth 1 "https://github.com/${REPO}.git" "${CLONE_DIR}/repo"
    install_from_source_dir "${CLONE_DIR}/repo"
    rm -rf "${CLONE_DIR}"
    trap - EXIT
  fi
fi

render_plugin_mcp_config() {
  local plugin_dir="$1"
  local bin_path="${plugin_dir}/bin/coord-broker"
  # Escape backslashes and double quotes for safe JSON embedding.
  local escaped_bin
  escaped_bin="$(printf '%s' "${bin_path}" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g')"
  cat > "${plugin_dir}/mcp_config.json" <<EOF
{
  "mcpServers": {
    "broker": {
      "command": "${escaped_bin}",
      "args": ["serve-mcp"]
    }
  }
}
EOF
}

render_plugin_mcp_config "${PLUGIN_DIR}"

if [[ "${NO_SYMLINK}" -eq 0 ]]; then
  mkdir -p "$(dirname "${BIN_LINK}")"
  ln -sf "${PLUGIN_DIR}/bin/coord-broker" "${BIN_LINK}"
  echo "CLI symlink: ${BIN_LINK} -> ${PLUGIN_DIR}/bin/coord-broker"
fi

echo ""
echo "Installed Coord Broker Antigravity plugin to: ${PLUGIN_DIR}"
echo "  - Plugin manifest: ${PLUGIN_DIR}/plugin.json"
echo "  - Plugin icon:     ${PLUGIN_DIR}/assets/logo.png"
echo "  - Binary:          ${PLUGIN_DIR}/bin/coord-broker"
echo ""
echo "Next steps:"
echo "  1. Open Antigravity -> Plugins to confirm 'Coord Broker' appears with its icon."
echo "     (If the Plugins UI cache hasn't refreshed yet, reload or restart Antigravity.)"
echo "  2. Open the 'Coord Broker' board from the right side pane '+' menu or left sidebar."
echo "  3. Optional: export GITLAB_TOKEN / GITLAB_API_URL / COORD_EDITOR if using CI watchers or custom editors."
