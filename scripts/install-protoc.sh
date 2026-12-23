#!/usr/bin/env bash
# Installs the pinned protoc into .tools, verified by checksum. The version is
# part of the generated files, so everyone must use the same one.
set -euo pipefail
cd "$(dirname "$0")/.."

version=37.1
case "$(uname -s)-$(uname -m)" in
  Linux-x86_64)
    platform=linux-x86_64
    sha256=46f17ec11a31c78aee697c1e588924b8a3c85d72ffbd10690f6b617a331e4bd8 ;;
  Linux-aarch64)
    platform=linux-aarch_64
    sha256=9a7af4dd2e1fbfd72d84cf8c98733198d0aae28966871e57dca5e90236cc7462 ;;
  Darwin-arm64)
    platform=osx-aarch_64
    sha256=54960dc0dd71d714d653ec2050bd3f3b0e8393f4c3f174dffc89445e5cee601f ;;
  Darwin-x86_64)
    platform=osx-x86_64
    sha256=47eb86a5ea0eed207916b81534774ab046036a66c2678cc3c2310c41cda9c2ed ;;
  *)
    echo "no pinned protoc for $(uname -s)-$(uname -m)" >&2
    exit 1 ;;
esac

dest=.tools/protoc-$version
if [[ -x $dest/bin/protoc ]]; then
  exit 0
fi
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL -o "$tmp/protoc.zip" \
  "https://github.com/protocolbuffers/protobuf/releases/download/v$version/protoc-$version-$platform.zip"
python3 - "$tmp/protoc.zip" "$sha256" "$tmp/out" <<'PY'
import hashlib, sys, zipfile
archive, want, dest = sys.argv[1:]
got = hashlib.sha256(open(archive, "rb").read()).hexdigest()
if got != want:
    sys.exit(f"checksum mismatch: got {got}, want {want}")
zipfile.ZipFile(archive).extractall(dest)
PY
chmod +x "$tmp/out/bin/protoc"
mkdir -p .tools
rm -rf "$dest"
mv "$tmp/out" "$dest"
