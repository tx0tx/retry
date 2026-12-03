// Package randx holds the process-wide random source used for jitter, so tests can make it reproducible.
package randx

import "math/rand/v2"

// Int64N returns a uniform value in [0, n). Tests may replace it; the default is the concurrency-safe
// top-level math/rand/v2 generator.
var Int64N = rand.Int64N
