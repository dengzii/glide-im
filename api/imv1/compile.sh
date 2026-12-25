#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")"

protoc --proto_path=. --go_out=paths=source_relative:. ./*.proto
