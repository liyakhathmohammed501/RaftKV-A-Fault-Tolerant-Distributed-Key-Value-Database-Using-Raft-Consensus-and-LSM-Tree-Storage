package storage

import (
	"errors"
	"fmt"
)

type CompactionOptions struct {
	OutputLevel          int
	DiscardTombstones    bool
	AllOlderDataIncluded bool
}

type LevelledSSTable struct {
	Table *SSTable
	Level int
}

// CompactSSTables merges inputs ordered newest to oldest.
// AllOlderDataIncluded must only be set when no older value can reappear from
// another SSTable or replica.
func CompactSSTables(outputPath string, inputs []*SSTable, options CompactionOptions) (*LevelledSSTable, error) {
	if len(inputs) == 0 {
		return nil, errors.New("compaction requires at least one SSTable")
	}
	if options.OutputLevel < 0 {
		return nil, errors.New("compaction output level cannot be negative")
	}
	if options.DiscardTombstones && !options.AllOlderDataIncluded {
		return nil, errors.New("cannot discard tombstones without including all older data")
	}

	latestByKey := make(map[string]Entry)
	for _, table := range inputs {
		if table == nil {
			return nil, errors.New("compaction input cannot be nil")
		}
		entries, err := table.ReadAll()
		if err != nil {
			return nil, fmt.Errorf("read compaction input: %w", err)
		}
		for _, entry := range entries {
			if _, exists := latestByKey[entry.Key]; exists {
				continue
			}
			latestByKey[entry.Key] = entry
		}
	}

	merged := make([]Entry, 0, len(latestByKey))
	for _, entry := range latestByKey {
		if options.DiscardTombstones && entry.Deleted {
			continue
		}
		merged = append(merged, entry)
	}

	table, err := WriteSSTable(outputPath, merged)
	if err != nil {
		return nil, fmt.Errorf("write compacted SSTable: %w", err)
	}
	return &LevelledSSTable{Table: table, Level: options.OutputLevel}, nil
}
