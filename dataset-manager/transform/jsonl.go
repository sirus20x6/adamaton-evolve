package transform

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
)

// scanJSONL invokes fn for every non-empty JSONL record in r. Empty
// lines and lines containing only whitespace are skipped. Decode
// errors are returned with the 1-indexed line number for diagnostics.
//
// Buffer is bumped to 16 MiB to handle the long-rationale rows common
// in DPO datasets — the default bufio scanner buffer (64 KiB) cuts
// them off mid-line.
func scanJSONL(r io.Reader, fn func(line int, row map[string]any) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		raw := sc.Bytes()
		if isBlank(raw) {
			continue
		}
		var row map[string]any
		if err := json.Unmarshal(raw, &row); err != nil {
			return fmt.Errorf("jsonl line %d: decode: %w", lineNo, err)
		}
		if err := fn(lineNo, row); err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("jsonl read: %w", err)
	}
	return nil
}

// writeJSONLRow encodes row as a single JSON object followed by '\n'.
// Output is sorted by key for deterministic byte equality across runs.
func writeJSONLRow(w io.Writer, row map[string]any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(row); err != nil {
		return fmt.Errorf("jsonl encode: %w", err)
	}
	return nil
}

func isBlank(b []byte) bool {
	for _, c := range b {
		if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
			return false
		}
	}
	return true
}
