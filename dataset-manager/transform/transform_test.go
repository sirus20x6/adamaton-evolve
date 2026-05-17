package transform_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirus20x6/adamaton-evolve/dataset-manager/transform"
)

func TestJSONLToParquetRoundtrip(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "in.jsonl")
	pq := filepath.Join(dir, "out.parquet")
	rt := filepath.Join(dir, "rt.jsonl")

	// Mixed types: strings, ints, floats, booleans, nulls, missing keys.
	mustWriteTransform(t, src,
		`{"id":1,"name":"alice","score":0.5,"flag":true,"note":"first"}`+"\n"+
			`{"id":2,"name":"bob","score":1.25,"flag":false}`+"\n"+
			`{"id":3,"name":"carol","score":null,"flag":true,"note":"third"}`+"\n")

	tr := transform.ForPair("jsonl", "parquet")
	if tr == nil {
		t.Fatal("ForPair(jsonl, parquet) returned nil")
	}
	if err := tr.Apply(context.Background(), src, pq); err != nil {
		t.Fatalf("jsonl->parquet Apply: %v", err)
	}
	if fi, err := os.Stat(pq); err != nil {
		t.Fatalf("parquet stat: %v", err)
	} else if fi.Size() == 0 {
		t.Fatalf("parquet file is empty")
	}

	rt2 := transform.ForPair("parquet", "jsonl")
	if rt2 == nil {
		t.Fatal("ForPair(parquet, jsonl) returned nil")
	}
	if err := rt2.Apply(context.Background(), pq, rt); err != nil {
		t.Fatalf("parquet->jsonl Apply: %v", err)
	}

	body, err := os.ReadFile(rt)
	if err != nil {
		t.Fatalf("read rt: %v", err)
	}
	out := string(body)
	for _, must := range []string{
		`"alice"`, `"bob"`, `"carol"`,
		`"first"`, `"third"`,
	} {
		if !strings.Contains(out, must) {
			t.Errorf("roundtrip output missing %q\n  body: %s", must, out)
		}
	}
	// 3 rows -> 3 newlines in the round-tripped output.
	if got := strings.Count(out, "\n"); got != 3 {
		t.Errorf("rt row count = %d, want 3\n  body: %s", got, out)
	}
}

func TestForPairUnknown(t *testing.T) {
	if got := transform.ForPair("avro", "parquet"); got != nil {
		t.Errorf("ForPair(avro, parquet) = %#v, want nil", got)
	}
}

func TestSupportedTargets(t *testing.T) {
	targets := transform.SupportedTargets("jsonl")
	var hasParquet bool
	for _, t := range targets {
		if t == "parquet" {
			hasParquet = true
		}
	}
	if !hasParquet {
		t.Errorf("SupportedTargets(jsonl) = %v, want to contain 'parquet'", targets)
	}
}

func mustWriteTransform(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
}
