package tests

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"raftkv/internal/storage"
)

func TestStorage(t *testing.T) {
	db := storage.NewEngine()

	db.Put("name", "Liyakhath")

	value, err := db.Get("name")
	if err != nil {
		t.Fatal(err)
	}

	if value != "Liyakhath" {
		t.Fatalf("expected Liyakhath, got %s", value)
	}

	db.Delete("name")

	_, err = db.Get("name")
	if err == nil {
		t.Fatal("expected key not found")
	}
}

func TestPersistentStorageReplaysWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raftkv.wal")

	db, err := storage.OpenEngine(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put("name", "Liyakhath"); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("city", "Vijayawada"); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete("name"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("after-close", "value"); err == nil {
		t.Fatal("expected write to a closed engine to fail")
	}

	db, err = storage.OpenEngine(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	value, err := db.Get("city")
	if err != nil {
		t.Fatal(err)
	}
	if value != "Vijayawada" {
		t.Fatalf("expected Vijayawada, got %s", value)
	}
	if _, err := db.Get("name"); err == nil {
		t.Fatal("expected deleted key to be absent after replay")
	}
}

func TestOpenEngineRejectsIncompleteWALRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raftkv.wal")
	if err := os.WriteFile(path, []byte("RKV"), 0600); err != nil {
		t.Fatal(err)
	}

	_, err := storage.OpenEngine(path)
	if !errors.Is(err, storage.ErrIncompleteRecord) {
		t.Fatalf("expected incomplete WAL record error, got %v", err)
	}
}

func TestOpenEngineRejectsCorruptWALRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raftkv.wal")
	wal, err := storage.OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.Append(storage.Record{Operation: storage.OpPut, Key: "key", Value: "value"}); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}

	file, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte("X"), 13); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	_, err = storage.OpenEngine(path)
	if !errors.Is(err, storage.ErrCorruptRecord) {
		t.Fatalf("expected corrupt WAL record error, got %v", err)
	}
}

func TestMemTableInsertUpdateDeleteAndFlush(t *testing.T) {
	table := storage.NewMemTable(40)

	if table.Insert("beta", "v") {
		t.Fatal("unexpected flush threshold after first insert")
	}
	if !table.Insert("alpha", "value") {
		t.Fatal("expected size limit to trigger flush")
	}
	beforeUpdate := table.ApproximateMemoryUsage()
	if !table.Insert("alpha", "x") {
		t.Fatal("expected table to remain above the size limit")
	}
	if got, want := table.ApproximateMemoryUsage(), beforeUpdate-4; got != want {
		t.Fatalf("expected updated memory usage %d, got %d", want, got)
	}

	entry, ok := table.Get("alpha")
	if !ok || entry.Deleted || entry.Value != "x" {
		t.Fatalf("unexpected lookup result: %+v, found=%t", entry, ok)
	}

	table.Delete("beta")
	entry, ok = table.Get("beta")
	if !ok || !entry.Deleted {
		t.Fatalf("expected tombstone for beta, got %+v, found=%t", entry, ok)
	}

	flushed := table.Flush()
	if got, want := []string{flushed[0].Key, flushed[1].Key}, []string{"alpha", "beta"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("expected sorted flush entries %v, got %v", want, got)
	}
	if len(table.Snapshot()) != 0 || table.ApproximateMemoryUsage() != 0 || table.ShouldFlush() {
		t.Fatal("expected flush to reset the memtable")
	}
}

func TestSSTableSortsIndexesAndKeepsLatestVersion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sstable-001")
	table, err := storage.WriteSSTable(path, []storage.Entry{
		{Key: "name", Value: "old"},
		{Key: "city", Value: "Vijayawada"},
		{Key: "name", Value: "Liyakhath"},
		{Key: "removed", Value: "old"},
		{Key: "removed", Deleted: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.WriteSSTable(path, []storage.Entry{{Key: "name", Value: "replacement"}}); err == nil {
		t.Fatal("expected writing over an existing SSTable to fail")
	}

	table, err = storage.OpenSSTable(path)
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()

	entry, found, err := table.Get("name")
	if err != nil {
		t.Fatal(err)
	}
	if !found || entry.Deleted || entry.Value != "Liyakhath" {
		t.Fatalf("unexpected latest name version: %+v, found=%t", entry, found)
	}

	entry, found, err = table.Get("removed")
	if err != nil {
		t.Fatal(err)
	}
	if !found || !entry.Deleted {
		t.Fatalf("expected tombstone, got %+v, found=%t", entry, found)
	}

	if _, found, err := table.Get("missing"); err != nil || found {
		t.Fatalf("expected missing key, found=%t, err=%v", found, err)
	}

	entries, err := table.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	gotKeys := make([]string, len(entries))
	for i, entry := range entries {
		gotKeys[i] = entry.Key
	}
	if want := []string{"city", "name", "removed"}; !reflect.DeepEqual(gotKeys, want) {
		t.Fatalf("expected sorted keys %v, got %v", want, gotKeys)
	}
}

func TestSSTableRejectsIncompleteRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sstable-001")
	table, err := storage.WriteSSTable(path, []storage.Entry{{Key: "key", Value: "value"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, info.Size()-1); err != nil {
		t.Fatal(err)
	}

	_, err = storage.OpenSSTable(path)
	if !errors.Is(err, storage.ErrIncompleteSSTable) {
		t.Fatalf("expected incomplete SSTable error, got %v", err)
	}
}

func TestCompactionKeepsTombstonesUnlessSafeToDiscard(t *testing.T) {
	dir := t.TempDir()
	old, err := storage.WriteSSTable(filepath.Join(dir, "old"), []storage.Entry{
		{Key: "city", Value: "Old City"},
		{Key: "removed", Value: "old value"},
		{Key: "unchanged", Value: "value"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()

	newer, err := storage.WriteSSTable(filepath.Join(dir, "newer"), []storage.Entry{
		{Key: "city", Value: "Vijayawada"},
		{Key: "removed", Deleted: true},
		{Key: "new", Value: "value"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer newer.Close()

	if _, err := storage.CompactSSTables(
		filepath.Join(dir, "unsafe"),
		[]*storage.SSTable{newer, old},
		storage.CompactionOptions{DiscardTombstones: true},
	); err == nil {
		t.Fatal("expected unsafe tombstone discard to fail")
	}

	compacted, err := storage.CompactSSTables(
		filepath.Join(dir, "level-1-preserving"),
		[]*storage.SSTable{newer, old},
		storage.CompactionOptions{OutputLevel: 1},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer compacted.Table.Close()

	entry, found, err := compacted.Table.Get("city")
	if err != nil {
		t.Fatal(err)
	}
	if !found || entry.Value != "Vijayawada" {
		t.Fatalf("expected newest city value, got %+v, found=%t", entry, found)
	}
	entry, found, err = compacted.Table.Get("removed")
	if err != nil {
		t.Fatal(err)
	}
	if !found || !entry.Deleted {
		t.Fatalf("expected tombstone to be retained, got %+v, found=%t", entry, found)
	}

	safeCompacted, err := storage.CompactSSTables(
		filepath.Join(dir, "level-1-dropping"),
		[]*storage.SSTable{newer, old},
		storage.CompactionOptions{
			OutputLevel:          1,
			DiscardTombstones:    true,
			AllOlderDataIncluded: true,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer safeCompacted.Table.Close()

	if _, found, err := safeCompacted.Table.Get("removed"); err != nil || found {
		t.Fatalf("expected safely discarded tombstone, found=%t, err=%v", found, err)
	}
}

func TestPersistentLSMTreeEndToEnd(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "raftkv.wal")

	db, err := storage.OpenEngine(walPath)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key-%04d", i)
		value := fmt.Sprintf("value-%04d", i)
		if err := db.Put(key, value); err != nil {
			t.Fatalf("insert %s: %v", key, err)
		}
	}

	value, err := db.Get("key-0500")
	if err != nil {
		t.Fatal(err)
	}
	if value != "value-0500" {
		t.Fatalf("expected value-0500, got %s", value)
	}
	allValues, err := db.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if len(allValues) != 1000 {
		t.Fatalf("expected 1000 stored records, got %d", len(allValues))
	}

	firstFlush, err := db.Flush()
	if err != nil {
		t.Fatal(err)
	}
	if firstFlush == nil {
		t.Fatal("expected Flush to create an SSTable")
	}
	if _, err := os.Stat(firstFlush.Table.Path()); err != nil {
		t.Fatalf("expected SSTable file to exist: %v", err)
	}
	walInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if walInfo.Size() != 0 {
		t.Fatalf("expected WAL to be checkpointed after flush, size is %d", walInfo.Size())
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = storage.OpenEngine(walPath)
	if err != nil {
		t.Fatal(err)
	}
	value, err = db.Get("key-0500")
	if err != nil || value != "value-0500" {
		t.Fatalf("restart should restore original value; got %q, err=%v", value, err)
	}

	if err := db.Put("key-0500", "latest-value"); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete("key-0001"); err != nil {
		t.Fatal(err)
	}
	secondFlush, err := db.Flush()
	if err != nil {
		t.Fatal(err)
	}
	if secondFlush == nil {
		t.Fatal("expected second Flush to create an SSTable")
	}

	compacted, err := db.CompactAll(1)
	if err != nil {
		t.Fatal(err)
	}
	if compacted.Level != 1 {
		t.Fatalf("expected compacted table at level 1, got %d", compacted.Level)
	}

	value, err = db.Get("key-0500")
	if err != nil || value != "latest-value" {
		t.Fatalf("expected latest value after compaction, got %q, err=%v", value, err)
	}
	if _, err := db.Get("key-0001"); err == nil {
		t.Fatal("expected deleted key to be absent after compaction")
	}

	values, err := db.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != 999 {
		t.Fatalf("expected 999 live records, got %d", len(values))
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = storage.OpenEngine(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	value, err = db.Get("key-0500")
	if err != nil || value != "latest-value" {
		t.Fatalf("restart should restore latest value; got %q, err=%v", value, err)
	}
	if _, err := db.Get("key-0001"); err == nil {
		t.Fatal("deleted key reappeared after restart")
	}
}
