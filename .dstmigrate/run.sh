#!/bin/sh
# Re-run the memberlist migration from upstream 5cd2c4b: the tool, then the
# hand edits. Files this fork adds (DST.md, dst_*.go, dst*_test.go) are set
# aside meanwhile, so the tool sees upstream's package alone.
# Usage: .dstmigrate/run.sh  (from the repo root)
set -e
# dstmigrate: $DSTMIGRATE, or built from the go-dst-kit checkout the
# go.work uses.
if [ -z "$DSTMIGRATE" ]; then
	DSTMIGRATE=$(mktemp -d)/dstmigrate
	(cd ../go-dst-kit-memberlist/dstlint && GOTOOLCHAIN=go1.25.0 go build -o "$DSTMIGRATE" ./cmd/dstmigrate)
fi
BASE=5cd2c4b
mkdir -p .dstmigrate/aside
for f in dst_*.go dst*_test.go dstbugs*.go dsthooks.go dstfixes.go; do [ -f "$f" ] && mv "$f" .dstmigrate/aside/; done
git checkout -q $BASE -- $(git ls-tree -r --name-only $BASE | grep '\.go$')
GOTOOLCHAIN=go1.25.0 "$DSTMIGRATE" -tests -test-world 'theRealWorld()' -real-fs '*_test.go' \
  -world 'Memberlist=$.world(),NetTransport=$.world(),MockNetwork=$.w,MockTransport=$.net.w,suspicion=$.w' . 2>&1 | grep -v '^rewrote' || true
python3 .dstmigrate/manual.py
mv .dstmigrate/aside/*.go . 2>/dev/null || true
gofmt -w $(git ls-files "*.go")
git reset -q  # run.sh checked files out of $BASE, which staged them; unstage
