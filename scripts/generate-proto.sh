#!/usr/bin/env bash
# Regenerates the Go code for proto/ with the pinned protoc and plugins.
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/install-protoc.sh
mkdir -p .tools/bin
go build -modfile=tools/go.mod -o .tools/bin/ \
  google.golang.org/protobuf/cmd/protoc-gen-go \
  google.golang.org/grpc/cmd/protoc-gen-go-grpc
PATH="$PWD/.tools/bin:$PATH" .tools/protoc-*/bin/protoc \
  --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  proto/raftpb/raft.proto proto/clusterpb/cluster.proto
