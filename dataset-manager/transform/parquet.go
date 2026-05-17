package transform

import (
	"context"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/parquet-go/parquet-go"
)

// schemaSniffRows is the upper bound on JSONL rows read during the
// schema-inference pass. Larger windows give more accurate type
// inference at the cost of memory; 1000 is plenty for typical DPO/SFT
// datasets whose rows are homogeneous from the first record.
const schemaSniffRows = 1000

// jsonlToParquet converts a JSONL source file into a parquet file.
//
// Strategy: two passes.
//  1. Read up to schemaSniffRows records to infer column types. Every
//     key seen at least once becomes a column; the inferred type is
//     the narrowest parquet type compatible with every observed value
//     (Bool < Int64 < Float64 < String, with String as the universal
//     fallback for mixed-type or object/array values).
//  2. Stream the full file through the parquet writer with the inferred
//     schema. Values are coerced to the inferred type or stringified
//     if they don't fit.
//
// All columns are written as Optional so null / missing keys round-trip
// cleanly. Object and array values are JSON-stringified into the
// corresponding String column.
type jsonlToParquetT struct{}

func (jsonlToParquetT) SourceFormat() string { return "jsonl" }
func (jsonlToParquetT) TargetFormat() string { return "parquet" }

func (jsonlToParquetT) Apply(ctx context.Context, srcPath, dstPath string) error {
	// Pass 1: infer schema.
	schema, err := inferJSONLSchema(srcPath)
	if err != nil {
		return fmt.Errorf("infer schema: %w", err)
	}

	// Pass 2: open output, stream rows through the writer.
	dst, err := os.Create(dstPath)
	if err != nil {
		return fmt.Errorf("create %q: %w", dstPath, err)
	}
	defer dst.Close()

	w := parquet.NewGenericWriter[map[string]any](dst, schema)

	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("open %q: %w", srcPath, err)
	}
	defer src.Close()

	if err := scanJSONL(src, func(_ int, row map[string]any) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		coerced := coerceRow(row, schema)
		if _, werr := w.Write([]map[string]any{coerced}); werr != nil {
			return fmt.Errorf("parquet write: %w", werr)
		}
		return nil
	}); err != nil {
		_ = w.Close()
		return err
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("parquet close: %w", err)
	}
	return nil
}

// parquetToJSONL reads a parquet file and writes each row as a single
// JSON line. Missing / null values are emitted as JSON null.
type parquetToJSONLT struct{}

func (parquetToJSONLT) SourceFormat() string { return "parquet" }
func (parquetToJSONLT) TargetFormat() string { return "jsonl" }

func (parquetToJSONLT) Apply(ctx context.Context, srcPath, dstPath string) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("open %q: %w", srcPath, err)
	}
	defer src.Close()
	info, err := src.Stat()
	if err != nil {
		return fmt.Errorf("stat %q: %w", srcPath, err)
	}

	pf, err := parquet.OpenFile(src, info.Size())
	if err != nil {
		return fmt.Errorf("open parquet %q: %w", srcPath, err)
	}
	// NewGenericReader[map[string]any] panics on schema-of-map; pass the
	// file's schema explicitly so the reader binds columns by name.
	r := parquet.NewGenericReader[map[string]any](pf, pf.Schema())
	defer r.Close()

	dst, err := os.Create(dstPath)
	if err != nil {
		return fmt.Errorf("create %q: %w", dstPath, err)
	}
	defer dst.Close()

	const batch = 256
	rows := make([]map[string]any, batch)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Pre-init each slot to a non-nil map so the reader can populate.
		for i := range rows {
			rows[i] = map[string]any{}
		}
		n, rerr := r.Read(rows)
		for i := 0; i < n; i++ {
			if err := writeJSONLRow(dst, rows[i]); err != nil {
				return err
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return fmt.Errorf("parquet read: %w", rerr)
		}
	}
	return nil
}

func init() {
	register(jsonlToParquetT{})
	register(parquetToJSONLT{})
}

// inferJSONLSchema reads the first schemaSniffRows records of srcPath
// and returns a parquet.Schema whose columns are the union of all keys
// observed, typed by the narrowest compatible type. Every column is
// Optional.
func inferJSONLSchema(srcPath string) (*parquet.Schema, error) {
	src, err := os.Open(srcPath)
	if err != nil {
		return nil, fmt.Errorf("open %q: %w", srcPath, err)
	}
	defer src.Close()

	colTypes := map[string]inferredType{}
	rowsSeen := 0

	err = scanJSONL(src, func(_ int, row map[string]any) error {
		if rowsSeen >= schemaSniffRows {
			return errSniffDone
		}
		rowsSeen++
		for k, v := range row {
			ct := observeType(v)
			if prev, ok := colTypes[k]; ok {
				colTypes[k] = widenType(prev, ct)
			} else {
				colTypes[k] = ct
			}
		}
		return nil
	})
	if err != nil && err != errSniffDone {
		return nil, err
	}
	if len(colTypes) == 0 {
		return nil, fmt.Errorf("no rows observed in %q", srcPath)
	}

	// Sort column names for deterministic schema layout — important
	// for content-hash stability across reruns of the same input.
	keys := make([]string, 0, len(colTypes))
	for k := range colTypes {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	group := parquet.Group{}
	for _, k := range keys {
		group[k] = parquet.Optional(nodeFor(colTypes[k]))
	}
	return parquet.NewSchema("root", group), nil
}

// errSniffDone is a sentinel returned from scanJSONL to break out of
// the schema-inference loop after schemaSniffRows. Discarded by the
// caller.
var errSniffDone = fmt.Errorf("sniff window exhausted")

// inferredType is the small lattice we infer over: Null < Bool < Int64
// < Float64 < String, with String as the universal top. Object / array
// values land in String (JSON-stringified) — Phase 1 does not infer
// nested parquet schemas.
type inferredType int

const (
	itNull inferredType = iota
	itBool
	itInt64
	itFloat64
	itString
)

func observeType(v any) inferredType {
	switch x := v.(type) {
	case nil:
		return itNull
	case bool:
		return itBool
	case float64:
		// JSON numbers always decode to float64 in Go's encoding/json,
		// even when they are integer-valued. Narrow to int64 when
		// possible so we can pick a tighter parquet type.
		if x == float64(int64(x)) {
			return itInt64
		}
		return itFloat64
	case string:
		return itString
	default:
		// object, array, etc. -> String (stringified)
		return itString
	}
}

func widenType(a, b inferredType) inferredType {
	if a > b {
		return a
	}
	return b
}

func nodeFor(t inferredType) parquet.Node {
	switch t {
	case itBool:
		return parquet.Leaf(parquet.BooleanType)
	case itInt64:
		return parquet.Leaf(parquet.Int64Type)
	case itFloat64:
		return parquet.Leaf(parquet.DoubleType)
	default:
		// Null / String / object / array all map to String. parquet
		// doesn't have a native null-only column type; Optional()
		// gives nullability around any leaf.
		return parquet.String()
	}
}

// coerceRow casts each value in row to the type its schema column
// expects. Mismatched types are stringified via JSON so the writer
// never panics on an unexpected value. Keys not in the schema are
// dropped (would otherwise trigger parquet-go's "unknown column"
// error).
func coerceRow(row map[string]any, schema *parquet.Schema) map[string]any {
	out := make(map[string]any, len(row))
	known := schemaColumns(schema)
	for k, v := range row {
		t, ok := known[k]
		if !ok {
			continue
		}
		out[k] = coerceValue(v, t)
	}
	return out
}

// schemaColumns returns the schema's top-level column name -> physical
// type. Used by coerceRow to decide how to cast each value.
func schemaColumns(schema *parquet.Schema) map[string]inferredType {
	out := map[string]inferredType{}
	for _, f := range schema.Fields() {
		out[f.Name()] = inferredFromNode(f)
	}
	return out
}

func inferredFromNode(n parquet.Node) inferredType {
	t := n.Type()
	if t == nil {
		return itString
	}
	switch t.Kind() {
	case parquet.Boolean:
		return itBool
	case parquet.Int64, parquet.Int32:
		return itInt64
	case parquet.Float, parquet.Double:
		return itFloat64
	default:
		return itString
	}
}

func coerceValue(v any, t inferredType) any {
	if v == nil {
		return nil
	}
	switch t {
	case itBool:
		if b, ok := v.(bool); ok {
			return b
		}
	case itInt64:
		if f, ok := v.(float64); ok {
			return int64(f)
		}
	case itFloat64:
		if f, ok := v.(float64); ok {
			return f
		}
	case itString:
		if s, ok := v.(string); ok {
			return s
		}
		// Stringify complex / mismatched values.
		return fmt.Sprintf("%v", v)
	}
	// Type didn't match expected; fall back to JSON-stringification.
	return fmt.Sprintf("%v", v)
}
