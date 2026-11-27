//go:build !dstbugs

package memberlist

// bug reports whether the planted bug (or candidate fix) name is switched
// on, for the deterministic simulation tests (DST.md). Only a build with
// the dstbugs tag can switch one on: here it is always false.
func bug(name string) bool { return false }
