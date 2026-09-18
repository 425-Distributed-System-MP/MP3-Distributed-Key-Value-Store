package config

import (
	"fmt"
	"os"
	"strings"
)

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

func LoadMachineIDFromEnv() (string, error) {
	id := os.Getenv("MACHINE_ID")
	if id == "" {
		return "", fmt.Errorf("MACHINE_ID environment variable is not set")
	}
	return id, nil
}

