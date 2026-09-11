package main

import (
	"encoding/json"
	"fmt"
	"os"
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
