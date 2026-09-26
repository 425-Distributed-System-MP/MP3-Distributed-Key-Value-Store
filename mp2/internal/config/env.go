package config

import (
	"fmt"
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
// MACHINE_ID env var. This ID must match an "id" entry in configs/machines.json.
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
