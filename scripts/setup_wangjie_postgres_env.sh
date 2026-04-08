#!/usr/bin/env bash
set -euo pipefail

POSTGRES_REPO_DEFAULT="https://github.com/wangjie-star/postgres.git"
POSTGRES_SRC_DEFAULT="${POSTGRES_SRC:-/workspace/postgres-wangjie}"
POSTGRES_PREFIX_DEFAULT="${POSTGRES_PREFIX:-/usr/local/pgsql-wangjie}"
DISKQUOTA_SRC_DEFAULT="${DISKQUOTA_SRC:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
JOBS_DEFAULT="${JOBS:-$(nproc)}"

POSTGRES_REPO="$POSTGRES_REPO_DEFAULT"
POSTGRES_SRC="$POSTGRES_SRC_DEFAULT"
POSTGRES_PREFIX="$POSTGRES_PREFIX_DEFAULT"
DISKQUOTA_SRC="$DISKQUOTA_SRC_DEFAULT"
JOBS="$JOBS_DEFAULT"
SKIP_APT=0
SKIP_TEST=0

usage() {
  cat <<USAGE
Usage: $(basename "$0") [options]

Build wangjie-star/postgres and build/test diskquota against it.

Options:
  --postgres-repo <url>      postgres repo URL (default: ${POSTGRES_REPO_DEFAULT})
  --postgres-src <path>      local postgres source directory (default: ${POSTGRES_SRC_DEFAULT})
  --postgres-prefix <path>   postgres install prefix (default: ${POSTGRES_PREFIX_DEFAULT})
  --diskquota-src <path>     diskquota source directory (default: repo root)
  --jobs <N>                 parallel build jobs (default: nproc)
  --skip-apt                 skip apt dependency installation
  --skip-test                skip diskquota installcheck
  -h, --help                 show this message
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --postgres-repo)
      POSTGRES_REPO="$2"; shift 2 ;;
    --postgres-src)
      POSTGRES_SRC="$2"; shift 2 ;;
    --postgres-prefix)
      POSTGRES_PREFIX="$2"; shift 2 ;;
    --diskquota-src)
      DISKQUOTA_SRC="$2"; shift 2 ;;
    --jobs)
      JOBS="$2"; shift 2 ;;
    --skip-apt)
      SKIP_APT=1; shift ;;
    --skip-test)
      SKIP_TEST=1; shift ;;
    -h|--help)
      usage; exit 0 ;;
    *)
      echo "Unknown option: $1" >&2
      usage
      exit 1 ;;
  esac
done

if [[ "$SKIP_APT" -eq 0 ]]; then
  apt-get update
  DEBIAN_FRONTEND=noninteractive apt-get install -y \
    build-essential bison flex libreadline-dev zlib1g-dev libssl-dev \
    libxml2-dev libxslt1-dev libicu-dev libperl-dev python3-dev tcl-dev \
    libkrb5-dev wget ca-certificates
fi

if [[ ! -d "$POSTGRES_SRC/.git" ]]; then
  git clone "$POSTGRES_REPO" "$POSTGRES_SRC"
fi

pushd "$POSTGRES_SRC" >/dev/null

# Rebase-safe refresh: keep local changes if user made any.
git fetch --all --tags

./configure --prefix="$POSTGRES_PREFIX" --enable-debug --enable-cassert
make -j"$JOBS"
make install

popd >/dev/null

export PATH="$POSTGRES_PREFIX/bin:$PATH"

PG_CONFIG_BIN="$POSTGRES_PREFIX/bin/pg_config"
if [[ ! -x "$PG_CONFIG_BIN" ]]; then
  echo "pg_config not found at $PG_CONFIG_BIN" >&2
  exit 1
fi

# Build diskquota extension against custom postgres.
pushd "$DISKQUOTA_SRC" >/dev/null

make clean || true
make PG_CONFIG="$PG_CONFIG_BIN" -j"$JOBS"
make PG_CONFIG="$PG_CONFIG_BIN" install

if [[ "$SKIP_TEST" -eq 0 ]]; then
  make PG_CONFIG="$PG_CONFIG_BIN" installcheck
fi

popd >/dev/null

echo "Done. Postgres installed at: $POSTGRES_PREFIX"
echo "Use with: export PATH=$POSTGRES_PREFIX/bin:\$PATH"
