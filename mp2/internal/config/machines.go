package config

import (
	"encoding/json"
	"fmt"
	"os"
)

// Machine is one entry in configs/machines.json: a machine ID and the
// host:port address it listens on.
type Machine struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

// LoadMachines reads the full list of known machines from a machines.json file.
func LoadMachines(path string) ([]Machine, error) {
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

// FindByID returns the machine entry with the given ID, if present.
func FindByID(machines []Machine, id string) (Machine, bool) {
	for _, m := range machines {
		if m.ID == id {
			return m, true
		}
	}
	return Machine{}, false
}
