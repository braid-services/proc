//go:build !darwin && !linux

package proc_test

import "testing"

func processCPU(*testing.B) int64 { return 0 }
