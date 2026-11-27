#!/bin/sh
# Re-run the rosedb migration from the base commit (ebb22b6): go-dst-kit's
# dstmigrate, then the hand edits in manual.py. Files this fork adds
# (dst*.go, batchid.go, dst_*_test.go) are set aside meanwhile.
# Usage: .dstmigrate/run.sh  (from the repo root; DSTKIT is go-dst-kit's
# checkout, default ../go-dst-kit-rosedb; the wal fork is ../wal via go.work)
set -e
BASE=ebb22b6
DSTKIT=${DSTKIT:-../go-dst-kit-rosedb}
BIN=$(mktemp -d)/dstmigrate
(cd "$DSTKIT/dstlint" && GOTOOLCHAIN=go1.25.0 go build -o "$BIN" ./cmd/dstmigrate)
mkdir -p .dstmigrate/aside
for f in dst*.go batchid*.go; do [ -f "$f" ] && mv "$f" .dstmigrate/aside/; done
git checkout -q $BASE -- $(git ls-tree -r --name-only $BASE | grep '\.go$')
GOTOOLCHAIN=go1.25.0 "$BIN" -world 'DB=$.w,Batch=$.db.w,Iterator=$.db.w,Watcher=$.w' . ./index 2>&1 | grep -v '^rewrote' || true
mv .dstmigrate/aside/*.go . 2>/dev/null || true
python3 .dstmigrate/manual.py
gofmt -w $(git ls-files '*.go') dst*.go batchid*.go
git reset -q
