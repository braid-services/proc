//go:build darwin || linux

package proc_test

import (
	"syscall"
	"testing"
)

// processCPU includes the driver, both ends of a link and the Go runtime.
func processCPU(b *testing.B) int64 {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		b.Fatal(err)
	}
	return u.Utime.Nano() + u.Stime.Nano()
}
