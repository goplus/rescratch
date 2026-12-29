package discovery

import "testing"

func TestSupplyBatch(t *testing.T) {
	for _, tc := range []struct {
		s    Supply
		want int64
	}{
		{Supply{}, 2},
		{Supply{Ready: 24, Dispatched: 24}, 24},
		{Supply{Ready: 25, Dispatched: 24}, 0},
		{Supply{Dispatched: 24, Remaining: new(int64(3))}, 3},
		{Supply{Paused: true}, 0},
	} {
		if n := tc.s.batch(); n != tc.want {
			t.Fatal(tc, n)
		}
	}
}
