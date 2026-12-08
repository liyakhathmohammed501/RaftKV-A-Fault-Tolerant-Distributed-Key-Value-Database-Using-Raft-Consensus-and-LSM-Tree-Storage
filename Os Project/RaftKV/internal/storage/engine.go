package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

var ErrKeyNotFound = errors.New("key not found")

type Engine struct {
	mu         sync.RWMutex
	memtable   *MemTable
	wal        *WAL
	tables     []*LevelledSSTable
	storageDir string
	nextTable  uint64
	closed     bool
}

func NewEngine() *Engine {
	return &Engine{
		memtable: NewMemTable(0),
	}
}

func OpenEngine(walPath string) (*Engine, error) {
	wal, err := OpenWAL(walPath)
	if err != nil {
		return nil, err
	}

	records, err := wal.Replay()
	if err != nil {
		closeErr := wal.Close()
		if closeErr != nil {
			return nil, fmt.Errorf("replay WAL: %w; close WAL: %v", err, closeErr)
		}
		return nil, fmt.Errorf("replay WAL: %w", err)
	}

	storageDir := filepath.Dir(walPath)
	tables, nextTable, err := openEngineSSTables(storageDir)
	if err != nil {
		closeErr := wal.Close()
		if closeErr != nil {
			return nil, fmt.Errorf("open SSTables: %w; close WAL: %v", err, closeErr)
		}
		return nil, err
	}

	engine := &Engine{
		memtable:   NewMemTable(defaultMemTableSize),
		wal:        wal,
		tables:     tables,
		storageDir: storageDir,
		nextTable:  nextTable,
	}
	for _, record := range records {
		switch record.Operation {
		case OpPut:
			engine.memtable.Insert(record.Key, record.Value)
		case OpDelete:
			engine.memtable.Delete(record.Key)
		}
	}
	return engine, nil
}

func (e *Engine) Put(key, value string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return errors.New("engine is closed")
	}
	if e.wal != nil {
		if err := e.wal.Append(Record{Operation: OpPut, Key: key, Value: value}); err != nil {
			return err
		}
	}
	e.memtable.Insert(key, value)
	if e.memtable.ShouldFlush() && e.storageDir != "" {
		if _, err := e.flushLocked(); err != nil {
			return fmt.Errorf("put is durable but flush completion failed: %w", err)
		}
	}
	return nil
}

func (e *Engine) Get(key string) (string, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return "", errors.New("engine is closed")
	}
	entry, ok := e.memtable.Get(key)
	if ok {
		if entry.Deleted {
			return "", ErrKeyNotFound
		}
		return entry.Value, nil
	}
	for _, table := range e.tables {
		entry, found, err := table.Table.Get(key)
		if err != nil {
			return "", err
		}
		if found {
			if entry.Deleted {
				return "", ErrKeyNotFound
			}
			return entry.Value, nil
		}
	}
	return "", errors.New("key not found")
}

func (e *Engine) Delete(key string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return errors.New("engine is closed")
	}
	if e.wal != nil {
		if err := e.wal.Append(Record{Operation: OpDelete, Key: key}); err != nil {
			return err
		}
	}
	e.memtable.Delete(key)
	if e.memtable.ShouldFlush() && e.storageDir != "" {
		if _, err := e.flushLocked(); err != nil {
			return fmt.Errorf("delete is durable but flush completion failed: %w", err)
		}
	}
	return nil
}

func (e *Engine) Flush() (*LevelledSSTable, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil, errors.New("engine is closed")
	}
	return e.flushLocked()
}

func (e *Engine) flushLocked() (*LevelledSSTable, error) {
	if e.storageDir == "" {
		return nil, errors.New("cannot flush an in-memory engine without a storage directory")
	}
	entries := e.memtable.Snapshot()
	if len(entries) == 0 {
		return nil, nil
	}

	path := e.nextSSTablePath(0)
	table, err := WriteSSTable(path, entries)
	if err != nil {
		return nil, err
	}
	levelled := &LevelledSSTable{Table: table, Level: 0}
	e.tables = append([]*LevelledSSTable{levelled}, e.tables...)
	e.memtable.Flush()
	if e.wal != nil {
		if err := e.wal.Reset(); err != nil {
			return levelled, fmt.Errorf("SSTable is committed but WAL reset failed: %w", err)
		}
	}
	return levelled, nil
}

func (e *Engine) CompactAll(outputLevel int) (*LevelledSSTable, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil, errors.New("engine is closed")
	}
	if len(e.tables) == 0 {
		return nil, errors.New("no SSTables to compact")
	}

	inputs := make([]*SSTable, len(e.tables))
	for i, table := range e.tables {
		inputs[i] = table.Table
	}
	result, err := CompactSSTables(
		e.nextSSTablePath(outputLevel),
		inputs,
		CompactionOptions{OutputLevel: outputLevel},
	)
	if err != nil {
		return nil, err
	}

	oldTables := e.tables
	e.tables = []*LevelledSSTable{result}
	var cleanupErr error
	for _, old := range oldTables {
		if err := old.Table.Close(); err != nil {
			cleanupErr = appendError(cleanupErr, fmt.Errorf("close compacted SSTable: %w", err))
			continue
		}
		if err := os.Remove(old.Table.Path()); err != nil {
			cleanupErr = appendError(cleanupErr, fmt.Errorf("remove compacted SSTable %q: %w", old.Table.Path(), err))
		}
	}
	if cleanupErr != nil {
		return result, fmt.Errorf("compaction output is committed but input cleanup failed: %w", cleanupErr)
	}
	return result, nil
}

func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil
	}
	e.closed = true

	var closeErr error
	if e.wal != nil {
		if err := e.wal.Close(); err != nil {
			closeErr = appendError(closeErr, fmt.Errorf("close WAL: %w", err))
		}
	}
	for _, table := range e.tables {
		if err := table.Table.Close(); err != nil {
			closeErr = appendError(closeErr, fmt.Errorf("close SSTable: %w", err))
		}
	}
	return closeErr
}

func (e *Engine) ShouldFlush() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.memtable.ShouldFlush()
}

func (e *Engine) Scan() (map[string]string, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return nil, errors.New("engine is closed")
	}
	result := make(map[string]string)
	for i := len(e.tables) - 1; i >= 0; i-- {
		entries, err := e.tables[i].Table.ReadAll()
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if entry.Deleted {
				delete(result, entry.Key)
			} else {
				result[entry.Key] = entry.Value
			}
		}
	}
	for _, entry := range e.memtable.Snapshot() {
		if entry.Deleted {
			delete(result, entry.Key)
		} else {
			result[entry.Key] = entry.Value
		}
	}
	return result, nil
}

func (e *Engine) Keys() ([]string, error) {
	values, err := e.Scan()
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys, nil
}

func (e *Engine) nextSSTablePath(level int) string {
	e.nextTable++
	name := fmt.Sprintf("sstable-L%03d-%020d.sst", level, e.nextTable)
	return filepath.Join(e.storageDir, name)
}

func openEngineSSTables(dir string) ([]*LevelledSSTable, uint64, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, fmt.Errorf("read storage directory: %w", err)
	}

	type tableFile struct {
		path     string
		level    int
		sequence uint64
	}
	var candidates []tableFile
	var latest uint64
	for _, file := range files {
		if file.IsDir() {
			continue
		}
		level, sequence, ok, err := parseSSTableName(file.Name())
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			continue
		}
		candidates = append(candidates, tableFile{
			path:     filepath.Join(dir, file.Name()),
			level:    level,
			sequence: sequence,
		})
		if sequence > latest {
			latest = sequence
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].sequence > candidates[j].sequence
	})

	tables := make([]*LevelledSSTable, 0, len(candidates))
	for _, candidate := range candidates {
		table, err := OpenSSTable(candidate.path)
		if err != nil {
			for _, opened := range tables {
				_ = opened.Table.Close()
			}
			return nil, 0, fmt.Errorf("open SSTable %q: %w", candidate.path, err)
		}
		tables = append(tables, &LevelledSSTable{Table: table, Level: candidate.level})
	}
	return tables, latest, nil
}

func parseSSTableName(name string) (int, uint64, bool, error) {
	if !strings.HasPrefix(name, "sstable-") || !strings.HasSuffix(name, ".sst") {
		return 0, 0, false, nil
	}
	parts := strings.Split(strings.TrimSuffix(strings.TrimPrefix(name, "sstable-"), ".sst"), "-")
	if len(parts) != 2 || !strings.HasPrefix(parts[0], "L") {
		return 0, 0, false, fmt.Errorf("invalid SSTable filename %q", name)
	}
	level, err := strconv.Atoi(strings.TrimPrefix(parts[0], "L"))
	if err != nil || level < 0 {
		return 0, 0, false, fmt.Errorf("invalid SSTable level in filename %q", name)
	}
	sequence, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil || sequence == 0 {
		return 0, 0, false, fmt.Errorf("invalid SSTable sequence in filename %q", name)
	}
	return level, sequence, true, nil
}

func appendError(current, next error) error {
	if current == nil {
		return next
	}
	return fmt.Errorf("%w; %v", current, next)
}
