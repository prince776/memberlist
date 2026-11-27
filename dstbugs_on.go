//go:build dstbugs

package memberlist

import (
	"os"
	"slices"
	"strings"
)

var activeBug = os.Getenv("DSTBUG")

// bug reports whether the planted bug (or candidate fix) name is switched
// on: one of the comma-separated names in $DSTBUG (only with the dstbugs
// tag).
func bug(name string) bool {
	return name != "" && slices.Contains(strings.Split(activeBug, ","), name)
}
