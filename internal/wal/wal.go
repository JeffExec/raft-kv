// Package wal implements a Write-Ahead Log for Raft state persistence.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	"github.com/openclaw/raft-kv/internal/raft"
)

const (
	// Record types
	recordState    byte = 0x01
	recordSnapshot byte = 0x02

	// File names
	walFileName      = "raft.wal"
	snapshotFileName = "raft.snapshot"

	// Magic number for WAL file
	walMagic = 0x52414654 // "RAFT"
)

var (
	ErrCorruptedWAL = errors.New("wal: corrupted log file")
	ErrChecksumMismatch = errors.New("wal: checksum mismatch")
)

// WAL implements the raft.Persister interface using a write-ahead log.
type WAL struct {
	mu       sync.Mutex
	dir      string
	walFile  *os.File
	writer   *bufio.Writer
	logger   *slog.Logger
}

// New creates a new WAL in the specified directory.
func New(dir string, logger *slog.Logger) (*WAL, error) {
	if logger == nil {
		logger = slog.Default()
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("wal: failed to create directory: %w", err)
	}

	walPath := filepath.Join(dir, walFileName)
	
	// Open or create WAL file
	f, err := os.OpenFile(walPath, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("wal: failed to open file: %w", err)
	}

	w := &WAL{
		dir:     dir,
		walFile: f,
		writer:  bufio.NewWriter(f),
		logger:  logger.With("component", "wal"),
	}

	// Check if file is new and write magic header
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("wal: failed to stat file: %w", err)
	}

	if info.Size() == 0 {
		if err := w.writeHeader(); err != nil {
			return nil, err
		}
	}

	return w, nil
}

// writeHeader writes the WAL file header.
func (w *WAL) writeHeader() error {
	header := make([]byte, 8)
	binary.LittleEndian.PutUint32(header[0:4], walMagic)
	binary.LittleEndian.PutUint32(header[4:8], 1) // Version

	if _, err := w.writer.Write(header); err != nil {
		return fmt.Errorf("wal: failed to write header: %w", err)
	}

	return w.writer.Flush()
}

// SaveState implements raft.Persister.
func (w *WAL) SaveState(state *raft.PersistentState) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	data, err := encodeState(state)
	if err != nil {
		return fmt.Errorf("wal: failed to encode state: %w", err)
	}

	// Calculate checksum
	checksum := crc32.ChecksumIEEE(data)

	// Write record: type (1) + length (4) + checksum (4) + data
	record := make([]byte, 9+len(data))
	record[0] = recordState
	binary.LittleEndian.PutUint32(record[1:5], uint32(len(data)))
	binary.LittleEndian.PutUint32(record[5:9], checksum)
	copy(record[9:], data)

	// Truncate file and rewrite (for simplicity - production would use segmented logs)
	if _, err := w.walFile.Seek(8, io.SeekStart); err != nil { // After header
		return fmt.Errorf("wal: seek failed: %w", err)
	}
	if err := w.walFile.Truncate(8); err != nil {
		return fmt.Errorf("wal: truncate failed: %w", err)
	}

	w.writer.Reset(w.walFile)
	
	if _, err := w.writer.Write(record); err != nil {
		return fmt.Errorf("wal: failed to write record: %w", err)
	}

	if err := w.writer.Flush(); err != nil {
		return fmt.Errorf("wal: flush failed: %w", err)
	}

	// Sync to disk for durability
	if err := w.walFile.Sync(); err != nil {
		return fmt.Errorf("wal: sync failed: %w", err)
	}

	w.logger.Debug("saved state", "term", state.CurrentTerm, "log_entries", len(state.Log))
	return nil
}

// LoadState implements raft.Persister.
func (w *WAL) LoadState() (*raft.PersistentState, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.walFile.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("wal: seek failed: %w", err)
	}

	// Read header
	header := make([]byte, 8)
	if _, err := io.ReadFull(w.walFile, header); err != nil {
		if err == io.EOF {
			return nil, nil // Empty file
		}
		return nil, fmt.Errorf("wal: failed to read header: %w", err)
	}

	magic := binary.LittleEndian.Uint32(header[0:4])
	if magic != walMagic {
		return nil, ErrCorruptedWAL
	}

	// Read records until EOF
	var lastState *raft.PersistentState
	reader := bufio.NewReader(w.walFile)

	for {
		// Read record type
		recordType, err := reader.ReadByte()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("wal: failed to read record type: %w", err)
		}

		// Read length
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(reader, lenBuf); err != nil {
			return nil, fmt.Errorf("wal: failed to read length: %w", err)
		}
		length := binary.LittleEndian.Uint32(lenBuf)

		// Read checksum
		checksumBuf := make([]byte, 4)
		if _, err := io.ReadFull(reader, checksumBuf); err != nil {
			return nil, fmt.Errorf("wal: failed to read checksum: %w", err)
		}
		expectedChecksum := binary.LittleEndian.Uint32(checksumBuf)

		// Read data
		data := make([]byte, length)
		if _, err := io.ReadFull(reader, data); err != nil {
			return nil, fmt.Errorf("wal: failed to read data: %w", err)
		}

		// Verify checksum
		actualChecksum := crc32.ChecksumIEEE(data)
		if actualChecksum != expectedChecksum {
			return nil, ErrChecksumMismatch
		}

		if recordType == recordState {
			state, err := decodeState(data)
			if err != nil {
				return nil, fmt.Errorf("wal: failed to decode state: %w", err)
			}
			lastState = state
		}
	}

	if lastState != nil {
		w.logger.Info("loaded state from WAL",
			"term", lastState.CurrentTerm,
			"voted_for", lastState.VotedFor,
			"log_entries", len(lastState.Log))
	}

	return lastState, nil
}

// SaveSnapshot implements raft.Persister.
func (w *WAL) SaveSnapshot(index uint64, term uint64, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	snapshotPath := filepath.Join(w.dir, snapshotFileName)
	
	// Write to temp file first
	tempPath := snapshotPath + ".tmp"
	f, err := os.Create(tempPath)
	if err != nil {
		return fmt.Errorf("wal: failed to create snapshot file: %w", err)
	}

	// Write header: index (8) + term (8) + data length (4) + checksum (4)
	header := make([]byte, 24)
	binary.LittleEndian.PutUint64(header[0:8], index)
	binary.LittleEndian.PutUint64(header[8:16], term)
	binary.LittleEndian.PutUint32(header[16:20], uint32(len(data)))
	binary.LittleEndian.PutUint32(header[20:24], crc32.ChecksumIEEE(data))

	if _, err := f.Write(header); err != nil {
		f.Close()
		os.Remove(tempPath)
		return fmt.Errorf("wal: failed to write snapshot header: %w", err)
	}

	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tempPath)
		return fmt.Errorf("wal: failed to write snapshot data: %w", err)
	}

	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tempPath)
		return fmt.Errorf("wal: failed to sync snapshot: %w", err)
	}

	if err := f.Close(); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("wal: failed to close snapshot: %w", err)
	}

	// Atomic rename
	if err := os.Rename(tempPath, snapshotPath); err != nil {
		return fmt.Errorf("wal: failed to rename snapshot: %w", err)
	}

	w.logger.Info("saved snapshot", "index", index, "term", term, "size", len(data))
	return nil
}

// LoadSnapshot implements raft.Persister.
func (w *WAL) LoadSnapshot() (index uint64, term uint64, data []byte, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	snapshotPath := filepath.Join(w.dir, snapshotFileName)
	
	f, err := os.Open(snapshotPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, 0, nil, nil
		}
		return 0, 0, nil, fmt.Errorf("wal: failed to open snapshot: %w", err)
	}
	defer f.Close()

	// Read header
	header := make([]byte, 24)
	if _, err := io.ReadFull(f, header); err != nil {
		return 0, 0, nil, fmt.Errorf("wal: failed to read snapshot header: %w", err)
	}

	index = binary.LittleEndian.Uint64(header[0:8])
	term = binary.LittleEndian.Uint64(header[8:16])
	length := binary.LittleEndian.Uint32(header[16:20])
	expectedChecksum := binary.LittleEndian.Uint32(header[20:24])

	data = make([]byte, length)
	if _, err := io.ReadFull(f, data); err != nil {
		return 0, 0, nil, fmt.Errorf("wal: failed to read snapshot data: %w", err)
	}

	actualChecksum := crc32.ChecksumIEEE(data)
	if actualChecksum != expectedChecksum {
		return 0, 0, nil, ErrChecksumMismatch
	}

	w.logger.Info("loaded snapshot", "index", index, "term", term, "size", len(data))
	return index, term, data, nil
}

// Close closes the WAL.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.walFile.Close()
}

// Encoding helpers - simple binary encoding

func encodeState(state *raft.PersistentState) ([]byte, error) {
	// Calculate size: term(8) + votedFor length(4) + votedFor + log count(4) + logs
	votedForBytes := []byte(state.VotedFor)
	size := 8 + 4 + len(votedForBytes) + 4
	for _, entry := range state.Log {
		size += 8 + 8 + 4 + len(entry.Command) // index + term + cmd length + cmd
	}

	buf := make([]byte, size)
	offset := 0

	// Term
	binary.LittleEndian.PutUint64(buf[offset:], state.CurrentTerm)
	offset += 8

	// VotedFor
	binary.LittleEndian.PutUint32(buf[offset:], uint32(len(votedForBytes)))
	offset += 4
	copy(buf[offset:], votedForBytes)
	offset += len(votedForBytes)

	// Log entries
	binary.LittleEndian.PutUint32(buf[offset:], uint32(len(state.Log)))
	offset += 4

	for _, entry := range state.Log {
		binary.LittleEndian.PutUint64(buf[offset:], entry.Index)
		offset += 8
		binary.LittleEndian.PutUint64(buf[offset:], entry.Term)
		offset += 8
		binary.LittleEndian.PutUint32(buf[offset:], uint32(len(entry.Command)))
		offset += 4
		copy(buf[offset:], entry.Command)
		offset += len(entry.Command)
	}

	return buf, nil
}

func decodeState(data []byte) (*raft.PersistentState, error) {
	if len(data) < 16 {
		return nil, ErrCorruptedWAL
	}

	state := &raft.PersistentState{}
	offset := 0

	// Term
	state.CurrentTerm = binary.LittleEndian.Uint64(data[offset:])
	offset += 8

	// VotedFor
	votedForLen := binary.LittleEndian.Uint32(data[offset:])
	offset += 4
	state.VotedFor = string(data[offset : offset+int(votedForLen)])
	offset += int(votedForLen)

	// Log entries
	logCount := binary.LittleEndian.Uint32(data[offset:])
	offset += 4

	state.Log = make([]raft.LogEntry, logCount)
	for i := uint32(0); i < logCount; i++ {
		state.Log[i].Index = binary.LittleEndian.Uint64(data[offset:])
		offset += 8
		state.Log[i].Term = binary.LittleEndian.Uint64(data[offset:])
		offset += 8
		cmdLen := binary.LittleEndian.Uint32(data[offset:])
		offset += 4
		state.Log[i].Command = make([]byte, cmdLen)
		copy(state.Log[i].Command, data[offset:offset+int(cmdLen)])
		offset += int(cmdLen)
	}

	return state, nil
}
