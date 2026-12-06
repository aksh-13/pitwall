package wire

import "testing"

// These exact values are also asserted in the Rust processor's tests
// (processor/src/twin.rs). The simulator and the processor must scramble a
// message ID the same way, or their fingerprints can never agree.
func TestMixIDKnownValues(t *testing.T) {
	cases := map[int64]uint64{
		1765000000123: 1026581148974659153,
		1:             10451216379200822465,
	}
	for in, want := range cases {
		if got := MixID(in); got != want {
			t.Errorf("MixID(%d) = %d, want %d", in, got, want)
		}
	}
}

func TestMixIDSpreadsNeighbours(t *testing.T) {
	// Timestamps one millisecond apart must not give nearby values, or
	// "lost one, double-counted its neighbour" could cancel out in a sum.
	a, b := MixID(1000), MixID(1001)
	diff := a - b
	if a < b {
		diff = b - a
	}
	if diff < 1<<32 {
		t.Errorf("MixID(1000)=%d and MixID(1001)=%d are too close", a, b)
	}
}
