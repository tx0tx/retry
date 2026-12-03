package resilience

import "time"

// epoch anchors the monotonic clock below. It carries a monotonic reading, so every Duration taken from it is
// immune to wall-clock steps.
var epoch = time.Now()

// Mono is the monotonic time since the process started. time.Now reads the wall clock and the monotonic clock,
// which costs two system calls on some platforms; the stages only need elapsed time, so they read this one.
func Mono() time.Duration { return time.Since(epoch) }

// At turns a Mono reading into a time.Time that compares and subtracts by the monotonic clock. Its wall-clock
// part is meaningless; do not format or store it.
func At(m time.Duration) time.Time { return epoch.Add(m) }
