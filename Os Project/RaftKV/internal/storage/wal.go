package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

var (
	ErrCorruptRecord    = errors.New("corrupt WAL record")
	ErrIncompleteRecord = errors.New("incomplete WAL record")
)

const (
	walHeaderSize    = 13
	walChecksumSize  = 4
	maxWALRecordSize = 64 << 20
)

var walMagic = [4]byte{'R', 'K', 'V', '1'}

type Operation byte

const (
	OpPut Operation = iota + 1
	OpDelete
)

type Record struct {
	Operation Operation
	Key       string
	Value     string
}

type WAL struct {
	mu       sync.Mutex
	file     *os.File
	closed   bool
	writeErr error
}

func OpenWAL(path string) (*WAL, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	return &WAL{file: file}, nil
}

func (w *WAL) Append(record Record) error {
	frame, err := encodeWALRecord(record)
	if err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("WAL is closed")
	}
	if w.writeErr != nil {
		return fmt.Errorf("WAL cannot accept writes after an earlier failure: %w", w.writeErr)
	}

	start, err := w.file.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("seek WAL: %w", err)
	}
	if err := writeAll(w.file, frame); err != nil {
		rollbackErr := w.rollback(start)
		if rollbackErr != nil {
			w.writeErr = fmt.Errorf("append WAL: %v; rollback failed: %w", err, rollbackErr)
			return w.writeErr
		}
		return fmt.Errorf("append WAL: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		w.writeErr = fmt.Errorf("sync WAL: %w", err)
		return w.writeErr
	}

	return nil
}

func (w *WAL) Replay() ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil, errors.New("WAL is closed")
	}
	if w.writeErr != nil {
		return nil, fmt.Errorf("WAL has an earlier write failure: %w", w.writeErr)
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek WAL for replay: %w", err)
	}

	var records []Record
	for {
		record, eof, err := readWALRecord(w.file)
		if err != nil {
			_, seekErr := w.file.Seek(0, io.SeekEnd)
			if seekErr != nil {
				return nil, fmt.Errorf("%w; failed to restore WAL position: %v", err, seekErr)
			}
			return nil, err
		}
		if eof {
			break
		}
		records = append(records, record)
	}

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return nil, fmt.Errorf("restore WAL position after replay: %w", err)
	}
	return records, nil
}

func (w *WAL) Reset() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return errors.New("WAL is closed")
	}
	if w.writeErr != nil {
		return fmt.Errorf("WAL has an earlier write failure: %w", w.writeErr)
	}
	if err := w.file.Truncate(0); err != nil {
		return fmt.Errorf("truncate WAL: %w", err)
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek reset WAL: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		w.writeErr = fmt.Errorf("sync reset WAL: %w", err)
		return w.writeErr
	}
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true

	syncErr := w.file.Sync()
	closeErr := w.file.Close()
	if syncErr != nil && closeErr != nil {
		return fmt.Errorf("sync WAL: %v; close WAL: %w", syncErr, closeErr)
	}
	if syncErr != nil {
		return fmt.Errorf("sync WAL: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close WAL: %w", closeErr)
	}
	return nil
}

func (w *WAL) rollback(offset int64) error {
	if err := w.file.Truncate(offset); err != nil {
		return err
	}
	if _, err := w.file.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	return nil
}

func encodeWALRecord(record Record) ([]byte, error) {
	if record.Operation != OpPut && record.Operation != OpDelete {
		return nil, fmt.Errorf("unsupported WAL operation %d", record.Operation)
	}
	if record.Operation == OpDelete && record.Value != "" {
		return nil, errors.New("DELETE WAL record cannot contain a value")
	}
	if len(record.Key)+len(record.Value) > maxWALRecordSize {
		return nil, fmt.Errorf("WAL record exceeds %d bytes", maxWALRecordSize)
	}

	frame := make([]byte, walHeaderSize+len(record.Key)+len(record.Value)+walChecksumSize)
	copy(frame[:4], walMagic[:])
	frame[4] = byte(record.Operation)
	binary.BigEndian.PutUint32(frame[5:9], uint32(len(record.Key)))
	binary.BigEndian.PutUint32(frame[9:13], uint32(len(record.Value)))
	payloadEnd := walHeaderSize + len(record.Key) + len(record.Value)
	copy(frame[walHeaderSize:payloadEnd], record.Key)
	copy(frame[walHeaderSize+len(record.Key):payloadEnd], record.Value)
	binary.BigEndian.PutUint32(frame[payloadEnd:], crc32.ChecksumIEEE(frame[:payloadEnd]))
	return frame, nil
}

func readWALRecord(reader io.Reader) (Record, bool, error) {
	var header [walHeaderSize]byte
	n, err := io.ReadFull(reader, header[:])
	if err == io.EOF && n == 0 {
		return Record{}, true, nil
	}
	if err != nil {
		return Record{}, false, fmt.Errorf("%w: header: %v", ErrIncompleteRecord, err)
	}
	if string(header[:4]) != string(walMagic[:]) {
		return Record{}, false, fmt.Errorf("%w: invalid record magic", ErrCorruptRecord)
	}

	op := Operation(header[4])
	if op != OpPut && op != OpDelete {
		return Record{}, false, fmt.Errorf("%w: unsupported operation %d", ErrCorruptRecord, op)
	}
	keySize := binary.BigEndian.Uint32(header[5:9])
	valueSize := binary.BigEndian.Uint32(header[9:13])
	payloadSize := uint64(keySize) + uint64(valueSize)
	if payloadSize > maxWALRecordSize {
		return Record{}, false, fmt.Errorf("%w: record exceeds %d bytes", ErrCorruptRecord, maxWALRecordSize)
	}
	if op == OpDelete && valueSize != 0 {
		return Record{}, false, fmt.Errorf("%w: DELETE record contains a value", ErrCorruptRecord)
	}

	payload := make([]byte, int(payloadSize))
	if _, err := io.ReadFull(reader, payload); err != nil {
		return Record{}, false, fmt.Errorf("%w: payload: %v", ErrIncompleteRecord, err)
	}
	var checksum [walChecksumSize]byte
	if _, err := io.ReadFull(reader, checksum[:]); err != nil {
		return Record{}, false, fmt.Errorf("%w: checksum: %v", ErrIncompleteRecord, err)
	}

	hash := crc32.NewIEEE()
	_, _ = hash.Write(header[:])
	_, _ = hash.Write(payload)
	if binary.BigEndian.Uint32(checksum[:]) != hash.Sum32() {
		return Record{}, false, fmt.Errorf("%w: checksum mismatch", ErrCorruptRecord)
	}

	key := string(payload[:keySize])
	value := string(payload[keySize:])
	return Record{Operation: op, Key: key, Value: value}, false, nil
}

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
