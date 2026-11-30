package asciinema

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jumpserver/koko/pkg/replay"
)

func TestIndependentCastParts(t *testing.T) {
	dir := t.TempDir()
	origin := time.Unix(100, 0)
	w, err := NewPartWriter(dir, 1, nil, WithTimestamp(origin))
	if err != nil {
		t.Fatal(err)
	}
	for i, data := range []string{"shell>\x1b[?1049h\x1b[Heditor", "!\x1b[?1049l"} {
		if err := w.WriteOutput(origin.Add(time.Duration(i+1)*time.Second), []byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	// The first part is already playable while the second is still recording.
	if _, err := os.Stat(filepath.Join(dir, filepath.Base(dir)+".0.part.cast.gz")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	m, err := replay.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Files) != 2 || m.Type != "asciicast" || m.Files[1].Start != 2000 {
		t.Fatal(m)
	}
	part, err := os.Open(filepath.Join(dir, m.Files[1].Name))
	if err != nil {
		t.Fatal(err)
	}
	defer part.Close()
	gz, err := gzip.NewReader(part)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	d := json.NewDecoder(gz)
	var h Header
	if err = d.Decode(&h); err != nil || h.Timestamp != 102 {
		t.Fatalf("header %+v: %v", h, err)
	}
	screen, err := newCastScreen(h)
	if err != nil {
		t.Fatal(err)
	}
	defer screen.close()
	for _, want := range []string{"editor", "shell>"} {
		var row []any
		if err := d.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if row[0] != float64(0) {
			t.Fatal(row[0])
		}
		if err := screen.write(row[2].(string)); err != nil {
			t.Fatal(err)
		}
		display, err := screen.formatter.FormatString()
		if err != nil || !strings.Contains(display, want) {
			t.Fatalf("screen missing %q: %q (%v)", want, display, err)
		}
	}
}

func TestRecoverInterruptedPart(t *testing.T) {
	dir := t.TempDir()
	start := time.Unix(100, 0)
	w, err := NewPartWriter(dir, 1, nil, WithTimestamp(start))
	if err != nil {
		t.Fatal(err)
	}
	for i, data := range []string{"one", "two", "three"} {
		if err = w.WriteOutput(start.Add(time.Duration(i+1)*time.Second), []byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate termination after a partial event and before the gzip footer.
	if _, err = w.gz.Write([]byte("[9,")); err != nil {
		t.Fatal(err)
	}
	if err = w.gz.Flush(); err != nil {
		t.Fatal(err)
	}
	if err = w.file.Close(); err != nil {
		t.Fatal(err)
	}
	w.screen.close()
	if err = RecoverParts(dir); err != nil {
		t.Fatal(err)
	}
	m, err := replay.Load(dir)
	if err != nil || len(m.Files) != 3 || m.Files[2].Start != 3000 || m.Files[2].End != 3000 {
		t.Fatalf("%+v: %v", m, err)
	}
	f, err := os.Open(filepath.Join(dir, m.Files[2].Name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	data, err := io.ReadAll(gz)
	if err != nil || !strings.Contains(string(data), "three") || strings.Contains(string(data), "[9,") {
		t.Fatalf("%q: %v", data, err)
	}
}
