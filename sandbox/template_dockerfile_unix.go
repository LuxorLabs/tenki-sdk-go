//go:build unix

package sandbox

import "syscall"

// A FIFO substituted between Stat and OpenFile must not block the descriptor check.
const dockerfileNonblock = syscall.O_NONBLOCK
