package proc

import "testing"

// Running the hooks allocates nothing per message for a lone tap, nor for
// taps that return no Done.
func TestThreadAllocatesNothing(t *testing.T) {
	done := Done(func(error) {})
	tap := func(_ SendInfo, md Metadata) (Metadata, Done) { return md, done }
	quiet := func(_ SendInfo, md Metadata) (Metadata, Done) { return md, nil }
	for name, fs := range map[string][]func(SendInfo, Metadata) (Metadata, Done){
		"a lone tap":        {tap},
		"taps with no Done": {quiet, quiet},
	} {
		if n := testing.AllocsPerRun(100, func() { _, _ = thread(fs, SendInfo{}, nil) }); n != 0 {
			t.Errorf("%s: %v allocations a message", name, n)
		}
	}
}
