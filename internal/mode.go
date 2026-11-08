package mp3

import (
	"fmt"

	"MP3-Distributed-Key-Value-Store/internal/store"
	"MP3-Distributed-Key-Value-Store/mp2/node"
)

// ResumeMode restores the mode this node last applied, so a restart is not
// mistaken for a switch. Call it before the node runs.
func (c *Coordinator) ResumeMode() error {
	if c.opts.Membership == nil {
		return nil
	}
	saved, found, err := c.opts.Store.ReadMode()
	if err != nil {
		return fmt.Errorf("read saved mode: %w", err)
	}
	if !found {
		return nil
	}
	mode, ok := node.ParseMode(saved.Mode)
	if !ok {
		return fmt.Errorf("saved mode %q is not a known mode", saved.Mode)
	}
	c.modeLock.Lock()
	defer c.modeLock.Unlock()
	c.appliedMode = saved
	c.opts.Membership.RestoreMode(mode, saved.Version)
	return nil
}

// SwitchMode applies the group's current mode to this node. Moving between
// Strong and Eventual clears the store first; the mode is then saved. It waits for
// puts and gets in flight and holds new ones.
//
// If the clear fails, nothing is saved and the error is returned.
func (c *Coordinator) SwitchMode() error {
	if c.opts.Membership == nil {
		return nil
	}
	c.modeLock.Lock()
	defer c.modeLock.Unlock()

	mode, known := c.opts.Membership.Mode()
	version := c.opts.Membership.ModeVersion()
	if !known || (mode.String() == c.appliedMode.Mode && version == c.appliedMode.Version) {
		return nil
	}
	if crosses(c.appliedMode, mode) {
		if err := c.opts.Store.Clear(); err != nil {
			return fmt.Errorf("clear for mode %s: %w", mode, err)
		}
	}
	record := store.ModeRecord{Mode: mode.String(), Version: version}
	if err := c.opts.Store.WriteMode(record); err != nil {
		return fmt.Errorf("save mode %s: %w", mode, err)
	}
	c.appliedMode = record
	return nil
}

// crosses reports whether mode is on the other side of Strong and Eventual from
// the one the stored data was written in.
func crosses(appliedMode store.ModeRecord, mode node.Mode) bool {
	was, _ := node.ParseMode(appliedMode.Mode)
	return (was == node.Strong) != (mode == node.Strong)
}
