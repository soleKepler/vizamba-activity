#!/usr/bin/env bash
# Build a release on this computer: the static program and the Docker image that holds the very same program.
# Usage: scripts/build-release.sh OUTPUT_FOLDER
# Then: upload the files to a draft release for the tag, and run the `release` workflow, which signs and publishes them.
set -euo pipefail
cd "$(dirname "$0")/.."
out="$1"
version="v$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -n1)"
[ -z "$(git status --porcelain)" ] || { echo "commit everything first" >&2; exit 1; }
mkdir -p "$out"
image="ghcr.io/solekepler/vizamba-activity"
docker build -t "$image:$version" -t "$image:latest" --label "org.opencontainers.image.source=https://github.com/soleKepler/vizamba-activity" .
name="soundera-activity-$version-linux-x86_64"
work="$(mktemp -d)"
box="$(docker create "$image:$version")"
trap 'rm -rf "$work"; docker rm "$box" > /dev/null' EXIT
mkdir "$work/$name"
docker cp -q "$box:/usr/local/bin/soundera-activity" "$work/$name/"
cp LICENSE README.md "$work/$name/"
cp -r deploy "$work/$name/deploy"
tar -C "$work" --owner=0 --group=0 --numeric-owner -czf "$out/$name.tar.gz" "$name"
docker save "$image:$version" "$image:latest" | gzip > "$out/image.tar.gz"
(cd "$out" && sha256sum "$name.tar.gz" > SHA256SUMS && sha256sum image.tar.gz > image.sha256)
ls -l "$out"
