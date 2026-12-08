package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

var (
	ErrCorruptSSTable    = errors.New("corrupt SSTable")
	ErrIncompleteSSTable = errors.New("incomplete SSTable")
)

const (
	sstableHeaderSize       = 8
	sstableRecordHeaderSize = 9
	sstableChecksumSize     = 4
	maxSSTableRecordSize    = 64 << 20
)

var sstableMagic = [sstableHeaderSize]byte{'R', 'K', 'V', 'S', 'T', '0', '0', '1'}

type SSTable struct {
	mu     sync.RWMutex
	file   *os.File
	path   string
	index  map[string]int64
	keys   []string
	bloom  *BloomFilter
	closed bool
}

func WriteSSTable(path string, entries []Entry) (table *SSTable, retErr error) {
	sortedEntries, err := latestSSTableEntries(entries)
	if err != nil {
		return nil, err
	}

	dir := filepath.Dir(path)
	temp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return nil, fmt.Errorf("create SSTable temporary file: %w", err)
	}
	tempPath := temp.Name()
	removeTemp := true
	defer func() {
		if removeTemp {
			if err := os.Remove(tempPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				if retErr == nil {
					retErr = fmt.Errorf("remove temporary SSTable: %w", err)
					if table != nil {
						_ = table.Close()
						table = nil
					}
				} else {
					retErr = fmt.Errorf("%w; remove temporary SSTable: %v", retErr, err)
				}
			}
		}
	}()

	if err := writeAll(temp, sstableMagic[:]); err != nil {
		_ = temp.Close()
		return nil, fmt.Errorf("write SSTable header: %w", err)
	}
	for _, entry := range sortedEntries {
		record, err := encodeSSTableRecord(entry)
		if err != nil {
			_ = temp.Close()
			return nil, err
		}
		if err := writeAll(temp, record); err != nil {
			_ = temp.Close()
			return nil, fmt.Errorf("write SSTable record: %w", err)
		}
	}

	syncErr := temp.Sync()
	closeErr := temp.Close()
	if syncErr != nil {
		return nil, fmt.Errorf("sync SSTable: %w", syncErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close SSTable: %w", closeErr)
	}
	if err := os.Link(tempPath, path); err != nil {
		return nil, fmt.Errorf("publish SSTable: %w", err)
	}

	return OpenSSTable(path)
}

func OpenSSTable(path string) (*SSTable, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open SSTable: %w", err)
	}
	fail := func(err error) (*SSTable, error) {
		_ = file.Close()
		return nil, err
	}

	stat, err := file.Stat()
	if err != nil {
		return fail(fmt.Errorf("stat SSTable: %w", err))
	}
	if stat.Size() < sstableHeaderSize {
		return fail(fmt.Errorf("%w: header", ErrIncompleteSSTable))
	}
	var magic [sstableHeaderSize]byte
	if n, err := file.ReadAt(magic[:], 0); err != nil || n != len(magic) {
		return fail(fmt.Errorf("%w: header: %v", ErrIncompleteSSTable, err))
	}
	if magic != sstableMagic {
		return fail(fmt.Errorf("%w: invalid file magic", ErrCorruptSSTable))
	}

	expectedItems := int((stat.Size() - sstableHeaderSize) / (sstableRecordHeaderSize + sstableChecksumSize))
	table := &SSTable{
		file:  file,
		path:  path,
		index: make(map[string]int64),
		bloom: NewBloomFilter(expectedItems),
	}

	offset := int64(sstableHeaderSize)
	var previousKey string
	hasPrevious := false
	for offset < stat.Size() {
		entry, nextOffset, err := readSSTableRecord(file, offset, stat.Size())
		if err != nil {
			return fail(err)
		}
		if hasPrevious && entry.Key <= previousKey {
			return fail(fmt.Errorf("%w: records are not uniquely sorted", ErrCorruptSSTable))
		}
		table.index[entry.Key] = offset
		table.keys = append(table.keys, entry.Key)
		table.bloom.Add(entry.Key)
		previousKey = entry.Key
		hasPrevious = true
		offset = nextOffset
	}
	if offset != stat.Size() {
		return fail(fmt.Errorf("%w: trailing bytes", ErrCorruptSSTable))
	}
	return table, nil
}

func (t *SSTable) Path() string {
	return t.path
}

func (t *SSTable) Get(key string) (Entry, bool, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if t.closed {
		return Entry{}, false, errors.New("SSTable is closed")
	}
	if !t.bloom.MayContain(key) {
		return Entry{}, false, nil
	}

	offset, ok := t.index[key]
	if !ok {
		return Entry{}, false, nil
	}
	stat, err := t.file.Stat()
	if err != nil {
		return Entry{}, false, fmt.Errorf("stat SSTable: %w", err)
	}
	entry, _, err := readSSTableRecord(t.file, offset, stat.Size())
	if err != nil {
		return Entry{}, false, err
	}
	return entry, true, nil
}

func (t *SSTable) ReadAll() ([]Entry, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if t.closed {
		return nil, errors.New("SSTable is closed")
	}
	stat, err := t.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat SSTable: %w", err)
	}
	entries := make([]Entry, 0, len(t.keys))
	for _, key := range t.keys {
		entry, _, err := readSSTableRecord(t.file, t.index[key], stat.Size())
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (t *SSTable) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return nil
	}
	t.closed = true
	if err := t.file.Close(); err != nil {
		return fmt.Errorf("close SSTable: %w", err)
	}
	return nil
}

func latestSSTableEntries(entries []Entry) ([]Entry, error) {
	sorted := append([]Entry(nil), entries...)
	for _, entry := range sorted {
		if entry.Deleted && entry.Value != "" {
			return nil, errors.New("SSTable tombstone cannot contain a value")
		}
		if len(entry.Key)+len(entry.Value) > maxSSTableRecordSize {
			return nil, fmt.Errorf("SSTable record exceeds %d bytes", maxSSTableRecordSize)
		}
	}
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].Key < sorted[j].Key
	})

	latest := make([]Entry, 0, len(sorted))
	for _, entry := range sorted {
		if len(latest) > 0 && latest[len(latest)-1].Key == entry.Key {
			latest[len(latest)-1] = entry
			continue
		}
		latest = append(latest, entry)
	}
	return latest, nil
}

func encodeSSTableRecord(entry Entry) ([]byte, error) {
	if entry.Deleted && entry.Value != "" {
		return nil, errors.New("SSTable tombstone cannot contain a value")
	}
	if len(entry.Key)+len(entry.Value) > maxSSTableRecordSize {
		return nil, fmt.Errorf("SSTable record exceeds %d bytes", maxSSTableRecordSize)
	}

	record := make([]byte, sstableRecordHeaderSize+len(entry.Key)+len(entry.Value)+sstableChecksumSize)
	if entry.Deleted {
		record[0] = byte(OpDelete)
	} else {
		record[0] = byte(OpPut)
	}
	binary.BigEndian.PutUint32(record[1:5], uint32(len(entry.Key)))
	binary.BigEndian.PutUint32(record[5:9], uint32(len(entry.Value)))
	payloadEnd := sstableRecordHeaderSize + len(entry.Key) + len(entry.Value)
	copy(record[sstableRecordHeaderSize:payloadEnd], entry.Key)
	copy(record[sstableRecordHeaderSize+len(entry.Key):payloadEnd], entry.Value)
	binary.BigEndian.PutUint32(record[payloadEnd:], crc32.ChecksumIEEE(record[:payloadEnd]))
	return record, nil
}

func readSSTableRecord(file *os.File, offset, fileSize int64) (Entry, int64, error) {
	if fileSize-offset < sstableRecordHeaderSize {
		return Entry{}, 0, fmt.Errorf("%w: record header", ErrIncompleteSSTable)
	}
	var header [sstableRecordHeaderSize]byte
	if n, err := file.ReadAt(header[:], offset); err != nil || n != len(header) {
		return Entry{}, 0, fmt.Errorf("%w: record header: %v", ErrIncompleteSSTable, err)
	}
	op := Operation(header[0])
	if op != OpPut && op != OpDelete {
		return Entry{}, 0, fmt.Errorf("%w: unsupported record operation %d", ErrCorruptSSTable, op)
	}
	keySize := binary.BigEndian.Uint32(header[1:5])
	valueSize := binary.BigEndian.Uint32(header[5:9])
	payloadSize := uint64(keySize) + uint64(valueSize)
	if payloadSize > maxSSTableRecordSize {
		return Entry{}, 0, fmt.Errorf("%w: record exceeds %d bytes", ErrCorruptSSTable, maxSSTableRecordSize)
	}
	if op == OpDelete && valueSize != 0 {
		return Entry{}, 0, fmt.Errorf("%w: tombstone contains a value", ErrCorruptSSTable)
	}

	recordSize := int64(sstableRecordHeaderSize) + int64(payloadSize) + sstableChecksumSize
	if recordSize > fileSize-offset {
		return Entry{}, 0, fmt.Errorf("%w: record payload", ErrIncompleteSSTable)
	}
	payload := make([]byte, int(payloadSize))
	if n, err := file.ReadAt(payload, offset+sstableRecordHeaderSize); err != nil || n != len(payload) {
		return Entry{}, 0, fmt.Errorf("%w: payload: %v", ErrIncompleteSSTable, err)
	}
	var checksum [sstableChecksumSize]byte
	if n, err := file.ReadAt(checksum[:], offset+int64(sstableRecordHeaderSize)+int64(payloadSize)); err != nil || n != len(checksum) {
		return Entry{}, 0, fmt.Errorf("%w: checksum: %v", ErrIncompleteSSTable, err)
	}

	hash := crc32.NewIEEE()
	_, _ = hash.Write(header[:])
	_, _ = hash.Write(payload)
	if binary.BigEndian.Uint32(checksum[:]) != hash.Sum32() {
		return Entry{}, 0, fmt.Errorf("%w: checksum mismatch", ErrCorruptSSTable)
	}

	entry := Entry{
		Key:     string(payload[:keySize]),
		Value:   string(payload[keySize:]),
		Deleted: op == OpDelete,
	}
	return entry, offset + recordSize, nil
}
