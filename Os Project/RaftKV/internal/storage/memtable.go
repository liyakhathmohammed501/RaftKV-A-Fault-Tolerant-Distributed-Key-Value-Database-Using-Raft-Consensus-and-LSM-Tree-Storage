package storage

import (
	"sort"
	"sync"
)

const (
	defaultMemTableSize      int64 = 4 << 20
	approximateEntryOverhead       = 16
)

type Entry struct {
	Key     string
	Value   string
	Deleted bool
}

type MemTable struct {
	mu        sync.RWMutex
	entries   map[string]Entry
	sizeLimit int64
	usedBytes int64
}

// NewMemTable creates a table with a flush threshold. A non-positive threshold disables it.
func NewMemTable(sizeLimit int64) *MemTable {
	return &MemTable{
		entries:   make(map[string]Entry),
		sizeLimit: sizeLimit,
	}
}

// Insert adds or updates an entry and reports whether the flush threshold is reached.
func (m *MemTable) Insert(key, value string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry := Entry{Key: key, Value: value}
	m.replace(entry)
	return m.shouldFlush()
}

// Delete records a tombstone and reports whether the flush threshold is reached.
func (m *MemTable) Delete(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.replace(Entry{Key: key, Deleted: true})
	return m.shouldFlush()
}

func (m *MemTable) Get(key string) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, ok := m.entries[key]
	return entry, ok
}

func (m *MemTable) ApproximateMemoryUsage() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.usedBytes
}

func (m *MemTable) ShouldFlush() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.shouldFlush()
}

// Flush returns the sorted entries and clears the table. Persist the returned entries first.
func (m *MemTable) Flush() []Entry {
	m.mu.Lock()
	defer m.mu.Unlock()

	entries := make([]Entry, 0, len(m.entries))
	for _, entry := range m.entries {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Key < entries[j].Key
	})

	m.entries = make(map[string]Entry)
	m.usedBytes = 0
	return entries
}

func (m *MemTable) Snapshot() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entries := make([]Entry, 0, len(m.entries))
	for _, entry := range m.entries {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Key < entries[j].Key
	})
	return entries
}

func (m *MemTable) replace(entry Entry) {
	if previous, ok := m.entries[entry.Key]; ok {
		m.usedBytes -= approximateEntrySize(previous)
	}
	m.entries[entry.Key] = entry
	m.usedBytes += approximateEntrySize(entry)
}

func (m *MemTable) shouldFlush() bool {
	return m.sizeLimit > 0 && m.usedBytes >= m.sizeLimit
}

func approximateEntrySize(entry Entry) int64 {
	return int64(approximateEntryOverhead + len(entry.Key) + len(entry.Value))
}
