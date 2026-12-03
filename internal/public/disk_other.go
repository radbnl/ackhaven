//go:build !(linux || darwin || freebsd)

package public

import "math"

// DiskFree cannot measure on this platform and reports "plenty", so that
// /health only depends on the database there.
func DiskFree(string) (uint64, error) { return math.MaxUint64, nil }
