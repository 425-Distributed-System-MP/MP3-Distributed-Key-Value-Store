package main

import (
	"Distributed-Log-Querier/internal/config"
	"encoding/json"

	"fmt"
	"log"
	"os"
	"sync"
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

func LoadNewMachine() (*Machine, *MembershipTracker, error) {

	configPath := "configs/machines.json"
	envPath := ".env"
	// testing workaround
	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		configPath = "../../configs/machines.json"
		envPath = "../../.env"
	}

	machine := &Machine{}
	tracker := &MembershipTracker{
		statusMap: make(map[Machine]bool),
		mu:        sync.Mutex{},
	}

	if err := config.LoadDotEnv(envPath); err != nil {
		log.Printf("failed to load .env file: %v", err)
		return machine, tracker, err
	}

	selfID, err := config.LoadMachineIDFromEnv()
	if err != nil {
		log.Printf("failed to load self config: %v", err)
		return machine, tracker, err
	}
	machine.ID = selfID

	allMachines, err := loadMachines(configPath)
	if err != nil {
		log.Printf("failed to load machines config: %v", err)
		return machine, tracker, err
	}

	for _, m := range allMachines {
		// dont let the machine track itself
		if m.ID == selfID {
			machine.Address = m.Address
		} else {
			tracker.mu.Lock()
			tracker.statusMap[m] = false
			tracker.mu.Unlock()
		}
	}

	return machine, tracker, nil

}
