package store

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

// ModeRecord is the mode and version a node last acted on; saved alongside the records.
type ModeRecord struct {
	Mode    string `json:"mode"`
	Version uint64 `json:"version"`
}

// ReadMode returns the saved mode, and false if there is none.
func (s *Store) ReadMode() (ModeRecord, bool, error) {
	data, err := os.ReadFile(filepath.Join(s.root, "MODE"))
	if errors.Is(err, os.ErrNotExist) {
		return ModeRecord{}, false, nil
	}
	if err != nil {
		return ModeRecord{}, false, err
	}
	var m ModeRecord
	if err := json.Unmarshal(data, &m); err != nil {
		return ModeRecord{}, false, err
	}
	return m, true, nil
}

func (s *Store) WriteMode(m ModeRecord) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return atomicWrite(filepath.Join(s.root, "MODE"), data)
}
