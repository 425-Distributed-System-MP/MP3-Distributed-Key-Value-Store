package mp3

import "testing"

// Eventual permits small quorums independently, including R=W=1 and R=W=2.
func TestQuorumFromEnv(t *testing.T) {
	for _, name := range []string{"READ_QUORUM", "WRITE_QUORUM"} {
		for _, tc := range []struct {
			value   string
			want    int
			wantErr bool
		}{
			{"1", 1, false},
			{"2", 2, false},
			{"3", 3, false},
			{"5", 5, false},
			{"0", 0, true},
			{"-1", 0, true},
			{"6", 0, true},
			{"", 0, true},
			{"invalid", 0, true},
		} {
			t.Run(name+"/"+tc.value, func(t *testing.T) {
				t.Setenv(name, tc.value)
				got, err := quorumFromEnv(name, 5)
				if (err != nil) != tc.wantErr {
					t.Fatalf("%s=%q: got error %v, wantErr=%t", name, tc.value, err, tc.wantErr)
				}
				if got != tc.want {
					t.Fatalf("%s=%q: got %d, want %d", name, tc.value, got, tc.want)
				}
			})
		}
	}
}
