package mp3

import "testing"

func TestQuorumsMustOverlap(t *testing.T) {
	for _, tc := range []struct {
		r, w, n int
		ok      bool
	}{
		{3, 3, 5, true},
		{1, 5, 5, true},
		{5, 1, 5, true},
		{2, 4, 5, true},
		{2, 2, 5, false},
		{2, 3, 5, false},
		{1, 1, 5, false},
	} {
		if err := checkQuorumsOverlap(tc.r, tc.w, tc.n); (err == nil) != tc.ok {
			t.Errorf("R=%d W=%d N=%d: expected ok=%v, got %v", tc.r, tc.w, tc.n, tc.ok, err)
		}
	}
}
