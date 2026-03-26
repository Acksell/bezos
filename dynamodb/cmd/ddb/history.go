package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// HistoryEntry records a single CLI invocation for recall.
type HistoryEntry struct {
	Timestamp time.Time `json:"timestamp"`
	Command   string    `json:"command"`         // "get", "query", "scan"
	Entity    string    `json:"entity"`          // entity type name
	Args      []string  `json:"args"`            // reconstructed CLI args (key=value, flags)
	RawCmd    string    `json:"raw_cmd"`         // full reconstructed command string
	Count     *int32    `json:"count,omitempty"` // result count (for query/scan)
}

const maxHistoryEntries = 100

// historyDirOverride allows tests to redirect history storage to a temp directory.
// When empty, the default ~/.bezos path is used.
var historyDirOverride string

// historyDir returns the path to the bezos config directory (~/.bezos).
func historyDir() (string, error) {
	if historyDirOverride != "" {
		return historyDirOverride, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("cannot determine home directory: %w", err)
	}
	return filepath.Join(home, ".bezos"), nil
}

// historyFilePath returns the path to the history file (~/.bezos/history.json).
func historyFilePath() (string, error) {
	dir, err := historyDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "history.json"), nil
}

// loadHistory reads history entries from disk.
// Returns an empty slice (not error) if the file doesn't exist.
func loadHistory() ([]HistoryEntry, error) {
	path, err := historyFilePath()
	if err != nil {
		return nil, err
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading history: %w", err)
	}

	var entries []HistoryEntry
	if err := json.Unmarshal(data, &entries); err != nil {
		// Corrupted file — start fresh
		return nil, nil
	}
	return entries, nil
}

// saveHistory writes history entries to disk, creating the directory if needed.
func saveHistory(entries []HistoryEntry) error {
	dir, err := historyDir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("creating config dir: %w", err)
	}

	path := filepath.Join(dir, "history.json")
	data, err := json.MarshalIndent(entries, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling history: %w", err)
	}
	return os.WriteFile(path, data, 0o644)
}

// appendHistory adds an entry to the history, trimming to maxHistoryEntries.
// Errors are silently ignored (history is best-effort).
func appendHistory(entry HistoryEntry) {
	entries, _ := loadHistory()
	entries = append(entries, entry)

	// Trim to max
	if len(entries) > maxHistoryEntries {
		entries = entries[len(entries)-maxHistoryEntries:]
	}

	_ = saveHistory(entries)
}

// buildHistoryEntry constructs a HistoryEntry from command components.
func buildHistoryEntry(command, entity string, kvArgs []string, flagArgs []string) HistoryEntry {
	// Build the raw command string
	parts := []string{"ddb", command, entity}
	parts = append(parts, kvArgs...)
	parts = append(parts, flagArgs...)

	raw := ""
	for i, p := range parts {
		if i > 0 {
			raw += " "
		}
		raw += p
	}

	return HistoryEntry{
		Timestamp: time.Now(),
		Command:   command,
		Entity:    entity,
		Args:      append(kvArgs, flagArgs...),
		RawCmd:    raw,
	}
}

// runHistory implements the `ddb history` subcommand.
func runHistory() error {
	fs := flag.NewFlagSet("history", flag.ContinueOnError)
	limit := fs.Int("n", 20, "number of recent entries to show")
	clearFlag := fs.Bool("clear", false, "clear all history")
	jsonOut := fs.Bool("json", false, "output as JSON")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}

	if *clearFlag {
		path, err := historyFilePath()
		if err != nil {
			return err
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("clearing history: %w", err)
		}
		fmt.Fprintln(os.Stderr, "history cleared")
		return nil
	}

	entries, err := loadHistory()
	if err != nil {
		return err
	}

	if len(entries) == 0 {
		fmt.Fprintln(os.Stderr, "no history")
		return nil
	}

	// Show most recent N entries
	start := 0
	if len(entries) > *limit {
		start = len(entries) - *limit
	}
	shown := entries[start:]

	if *jsonOut {
		return writeJSONStdout(shown)
	}

	for i, e := range shown {
		idx := start + i + 1 // 1-based index
		ts := e.Timestamp.Local().Format("Jan 02 15:04")
		countStr := ""
		if e.Count != nil {
			countStr = fmt.Sprintf(" → %d items", *e.Count)
		}
		fmt.Fprintf(os.Stderr, "%3d  %s  %s%s\n", idx, ts, e.RawCmd, countStr)
	}

	return nil
}

func printHistoryUsage() {
	fmt.Print(`ddb history - Show recent query history

Usage:
  ddb history [flags]

Flags:
  -n N        Number of recent entries to show (default 20)
  --clear     Clear all history
  --json      Output as JSON

Examples:
  ddb history
  ddb history -n 50
  ddb history --json
  ddb history --clear
`)
}
