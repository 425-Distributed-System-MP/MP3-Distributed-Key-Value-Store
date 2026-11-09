package config

import (
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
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

// LoadEnvVar returns the value of the named environment variable or an error if
// it is missing from the process environment.
func LoadEnvVar(name string) (string, error) {
	value := os.Getenv(name)
	if value == "" {
		return "", fmt.Errorf("%s environment variable is not set", name)
	}
	return value, nil
}

// LoadEnvVarOr returns the value of the named environment variable, or fallback
// if it is not set.
func LoadEnvVarOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

// LoadEnvInt returns the named environment variable as a number, or an error if
// it is missing or not a number.
func LoadEnvInt(name string) (int, error) {
	text, err := LoadEnvVar(name)
	if err != nil {
		return 0, err
	}
	value, err := strconv.Atoi(text)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: expected a number", name, text)
	}
	return value, nil
}

// LoadEnvDuration returns the named environment variable as a positive duration,
// or fallback if it is not set.
func LoadEnvDuration(name string, fallback time.Duration) (time.Duration, error) {
	text := os.Getenv(name)
	if text == "" {
		return fallback, nil
	}
	value, err := time.ParseDuration(text)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("invalid %s %q: expected a positive duration such as 5s", name, text)
	}
	return value, nil
}

// Self returns this machine's entry, named by the MACHINE_ID env var.
func Self(machines []Machine) (*Machine, error) {
	id, err := LoadEnvVar("MACHINE_ID")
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
	id, err := LoadEnvVar("INTRODUCER_ID")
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
	introducerId, err := LoadEnvVar("INTRODUCER_ID")

	if err != nil {
		log.Fatalf("failed to load introducer ID: %v", err)
		return false
	}

	return m.ID == introducerId
}
