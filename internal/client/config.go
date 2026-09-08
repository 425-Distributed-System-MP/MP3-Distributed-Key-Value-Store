package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

type Machine struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

func loadMachines(path string) ([]Machine, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read machines file %q: %w", path, err)
	}

	var machines []Machine
	if err := json.Unmarshal(data, &machines); err != nil {
		return nil, fmt.Errorf("failed to parse machines file %q: %w", path, err)
	}

	return machines, nil
}

func loadDotEnv(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("failed to read env file %q: %w", path, err)
	}

	for line := range strings.SplitSeq(string(data), "\n") {
		if key, value, ok := strings.Cut(strings.TrimSpace(line), "="); ok {
			os.Setenv(strings.TrimSpace(key), strings.TrimSpace(value))
		}
	}

	return nil
}

func loadMachineIDFromEnv() (string, error) {
	id := os.Getenv("MACHINE_ID")
	if id == "" {
		return "", fmt.Errorf("MACHINE_ID environment variable is not set")
	}
	return id, nil
}
