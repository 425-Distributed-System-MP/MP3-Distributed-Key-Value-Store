package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
)

func mergeSummaries(sources []summary) (summary, error) {
	if len(sources) == 0 {
		return summary{}, errors.New("no summaries to merge")
	}
	cfg := sources[0].Settings
	if len(sources) > 1 && cfg.StartAt == "" {
		return summary{}, errors.New("distributed summaries must share a start-at timestamp")
	}
	cfg.Clients = 0
	seen := make(map[string]bool)
	var clients []clientResult
	for _, source := range sources {
		s := source.Settings
		if s.workload() != cfg.workload() || (s.workload() == "hotspot" && (s.HotKeys != cfg.HotKeys || s.HotProbability != cfg.HotProbability)) {
			return summary{}, errors.New("summaries have different key distributions")
		}
		if s.RunID != cfg.RunID || s.StartAt != cfg.StartAt || s.Seed != cfg.Seed || s.Prefix != cfg.Prefix || s.Keys != cfg.Keys || s.Size != cfg.Size || s.Duration != cfg.Duration || s.Timeout != cfg.Timeout {
			return summary{}, errors.New("summaries have different trial IDs, schedules, seeds, datasets, or durations/timeouts")
		}
		if !source.Complete || len(source.Clients) != s.Clients {
			return summary{}, errors.New("cannot merge an incomplete benchmark")
		}
		for _, client := range source.Clients {
			if seen[client.ID] {
				return summary{}, fmt.Errorf("duplicate client ID %q", client.ID)
			}
			seen[client.ID] = true
			clients = append(clients, client)
		}
		cfg.Clients += s.Clients
	}
	cfg.Address, cfg.ClientID = "multiple coordinators", "merged"
	return summarize(cfg, clients), nil
}

func mergeCommand(args []string) error {
	flags := flag.NewFlagSet("benchmark merge", flag.ContinueOnError)
	output := flags.String("output", "", "new aggregate JSON file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *output == "" || flags.NArg() == 0 {
		return errors.New("usage: benchmark merge -output combined.json summary1.json summary2.json ...")
	}
	var sources []summary
	for _, path := range flags.Args() {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var result summary
		if err := json.Unmarshal(data, &result); err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		sources = append(sources, result)
	}
	combined, err := mergeSummaries(sources)
	if err != nil {
		return err
	}
	combined.Sources = flags.Args()
	data, err := json.MarshalIndent(combined, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.OpenFile(*output, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(append(data, '\n'))
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	fmt.Printf("Combined %d clients: %.3f successful ops/s, %.3f ms mean latency\n", combined.Settings.Clients, combined.Throughput, combined.MeanLatencyMS)
	if combined.Stats.Failed() != 0 {
		return errors.New("aggregate contains unsuccessful operations")
	}
	return nil
}
