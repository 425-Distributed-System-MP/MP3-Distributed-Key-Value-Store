package config

import (
	"fmt"
	"log"
	"os"
	"strings"
)

// LoadDotEnv reads simple KEY=VALUE lines from the given file and sets them as process environment variables
func LoadDotEnv(path string) error {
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

// LoadMachineIDFromEnv returns this process's own machine ID, as set by the
// MACHINE_ID env var. This ID must match an "id" entry in config/machines.json.
func LoadMachineIDFromEnv() (string, error) {
	id := os.Getenv("MACHINE_ID")
	if id == "" {
		return "", fmt.Errorf("MACHINE_ID environment variable is not set")
	}
	return id, nil
}

// LoadIntroducerIDFromEnv returns the machine ID of the well-known introducer,
// as set by the INTRODUCER_ID env var. Every machine (including the
// introducer itself) reads this so it can tell whether it is the introducer.
func LoadIntroducerIDFromEnv() (string, error) {
	id := os.Getenv("INTRODUCER_ID")
	if id == "" {
		return "", fmt.Errorf("INTRODUCER_ID environment variable is not set")
	}
	return id, nil
}

// LoadIntroducerPortFromEnv returns the port the introducer's membership
// service listens on, as set by the INTRODUCER_PORT env var. Joiners dial the
// introducer at this port.
func LoadIntroducerPortFromEnv() (string, error) {
	port := os.Getenv("INTRODUCER_PORT")
	if port == "" {
		return "", fmt.Errorf("INTRODUCER_PORT environment variable is not set")
	}
	return port, nil
}

// LoadLogsFileFromEnv returns the path of this machine's log file, as set by
// the LOGS_FILE env var. The membership service writes its log there and the
// log querier searches it.
func LoadLogsFileFromEnv() (string, error) {
	path := os.Getenv("LOGS_FILE")
	if path == "" {
		return "", fmt.Errorf("LOGS_FILE environment variable is not set")
	}
	return path, nil
}

// LoadMachinePortFromEnv returns the port this machine's membership service
// listens on, as set by the MACHINE_PORT env var.
func LoadMachinePortFromEnv() (string, error) {
	port := os.Getenv("MACHINE_PORT")
	if port == "" {
		return "", fmt.Errorf("MACHINE_PORT environment variable is not set")
	}
	return port, nil
}

// Self returns this machine's entry, named by the MACHINE_ID env var.
func Self(machines []Machine) (*Machine, error) {
	id, err := LoadMachineIDFromEnv()
	if err != nil {
		return nil, err
	}
	m, ok := FindByID(machines, id)
	if !ok {
		return nil, fmt.Errorf("machine ID %q (from MACHINE_ID) not found in config/machines.json", id)
	}
	return m, nil
}

// Introducer returns the introducer's entry, named by the INTRODUCER_ID env var.
func Introducer(machines []Machine) (*Machine, error) {
	id, err := LoadIntroducerIDFromEnv()
	if err != nil {
		return nil, err
	}
	m, ok := FindByID(machines, id)
	if !ok {
		return nil, fmt.Errorf("introducer ID %q (from INTRODUCER_ID) not found in config/machines.json", id)
	}
	return m, nil
}

func (m *Machine) IsIntroducer() bool {
	introducerId, err := LoadIntroducerIDFromEnv()

	if err != nil {
		log.Fatalf("failed to load introducer ID: %v", err)
		return false
	}

	return m.ID == introducerId
}
