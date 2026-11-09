package main

import (
	"context"
	"encoding/csv"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestUniformSequenceRemainsCompatible(t *testing.T) {
	cfg := testSettings(t)
	cfg.Keys = 100000
	stream := newStream(cfg, 0)
	// First requests from the existing Strong c1 run (seed 425, client vm1).
	keys := []int{52426, 35597, 46407, 95575, 58663, 42507, 8560, 7333, 13296, 63177, 17430, 41598}
	puts := []bool{true, false, false, true, true, false, false, true, false, true, false, true}
	for i, want := range keys {
		key, put, _ := stream.next(uint64(i), cfg.Keys)
		if key != want || put != puts[i] {
			t.Fatalf("uniform request %d changed: key=%d put=%v", i, key, put)
		}
	}
}

func TestHotspotDistributionAndRepeatability(t *testing.T) {
	cfg := testSettings(t)
	cfg.Keys, cfg.Workload, cfg.HotKeys, cfg.HotProbability = 100000, "hotspot", 10, .99
	other := cfg
	other.RunID = "rr-variant"
	a, b := newStream(cfg, 0), newStream(other, 0)
	var total, hot [2]int
	seen := make(map[int]bool)
	for i := uint64(0); i < 200000; i++ {
		key, put, _ := a.next(i, cfg.Keys)
		otherKey, otherPut, _ := b.next(i, cfg.Keys)
		if key != otherKey || put != otherPut || key < 0 || key >= cfg.Keys {
			t.Fatal("compared variants must share the same valid key/operation sequence")
		}
		op := 0
		if put {
			op = 1
		}
		total[op]++
		if key < cfg.HotKeys {
			hot[op]++
			seen[key] = true
		}
	}
	for op := range total {
		ratio := float64(hot[op]) / float64(total[op])
		if total[op] != 100000 || ratio < .985 || ratio > .995 {
			t.Fatalf("incorrect operation mix or hotspot probability: total=%v hot=%v", total, hot)
		}
	}
	if len(seen) != 10 {
		t.Fatal("not all ten hot keys were selected")
	}
	for _, p := range []float64{0, 1, math.NaN(), math.Inf(1)} {
		cfg.HotProbability = p
		if cfg.validate() == nil {
			t.Fatalf("accepted invalid probability %v", p)
		}
	}
	cfg.HotProbability, cfg.HotKeys = .99, cfg.Keys
	if cfg.validate() == nil {
		t.Fatal("accepted an empty cold key range")
	}
}

func TestHotspotSamplesAndMergedAccounting(t *testing.T) {
	cfg := testSettings(t)
	cfg.Workload, cfg.HotKeys, cfg.HotProbability = "hotspot", 2, .8
	cfg.StartAt = time.Now().Add(time.Second).UTC().Format(time.RFC3339Nano)
	result, err := benchmark(context.Background(), cfg, testClient(t, cfg, false))
	if err != nil || !result.Complete {
		t.Fatalf("benchmark: %v", err)
	}
	var counts statistics
	for i := 1; i <= cfg.Clients; i++ {
		file, err := os.Open(filepath.Join(cfg.Output, "client-00"+strconv.Itoa(i)+".csv"))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := csv.NewReader(file).ReadAll()
		file.Close()
		if err != nil || rows[0][7] != "key_group" {
			t.Fatalf("missing key group: %v", err)
		}
		for _, row := range rows[1:] {
			key, _ := strconv.Atoi(strings.TrimPrefix(row[2], "bench-"))
			want := "cold"
			if key < cfg.HotKeys {
				want = "hot"
			}
			if row[7] != want {
				t.Fatal("raw key group does not match selected key")
			}
			if row[1] == "GET" {
				if want == "hot" {
					counts.HotGets++
				} else {
					counts.ColdGets++
				}
			} else {
				if want == "hot" {
					counts.HotPuts++
				} else {
					counts.ColdPuts++
				}
			}
		}
	}
	s := result.Stats
	if s.HotGets != counts.HotGets || s.HotPuts != counts.HotPuts || s.ColdGets != counts.ColdGets || s.ColdPuts != counts.ColdPuts || s.HotGets+s.ColdGets != s.Gets || s.HotPuts+s.ColdPuts != s.Puts {
		t.Fatal("hot/cold totals do not match raw samples")
	}
	merged, err := mergeSummaries([]summary{result})
	if err != nil || merged.Stats.HotGets != s.HotGets {
		t.Fatalf("lost hot-key accounting during merge: %v", err)
	}
	other := result
	other.Settings.Workload = "uniform"
	if _, err := mergeSummaries([]summary{result, other}); err == nil || !strings.Contains(err.Error(), "key distributions") {
		t.Fatal("mixed distributions were accepted")
	}
}
