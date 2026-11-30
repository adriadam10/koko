package asciinema

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"time"
	"unicode/utf8"

	"github.com/charmbracelet/x/ansi/parser"
	"github.com/jumpserver/koko/pkg/replay"
)

// PartWriter writes one gzip stream per part. A sealed part is immediately
// playable. Only the current .open file can lack a gzip footer after a crash.
type PartWriter struct {
	dir         string
	limit       int
	header      Header
	manifest    replay.Manifest
	screen      *castScreen
	wrap        func(*os.File) io.Writer
	file        *os.File
	gz          *gzip.Writer
	start, last float64
	used        int
	err         error
}

// The caller serializes writes, syncs and close for its session.
func NewPartWriter(dir string, limit int, wrap func(*os.File) io.Writer, opts ...Option) (*PartWriter, error) {
	cfg := NewWriter(nil, opts...)
	h := cfg.header()
	if limit <= 0 || h.Timestamp <= 0 {
		return nil, errors.New("invalid cast recording configuration")
	}
	// An empty or implausibly large requested PTY must not allocate an unbounded screen.
	if h.Width <= 0 || h.Width > 65535 || h.Height <= 0 || h.Height > 65535 || int64(h.Width)*int64(h.Height) > 1<<20 {
		h.Width, h.Height = 80, 40
	}
	s, err := newCastScreen(h)
	if err != nil {
		return nil, err
	}
	w := &PartWriter{dir: dir, limit: limit, header: h, screen: s, wrap: wrap,
		manifest: replay.Manifest{ID: filepath.Base(dir), Type: "asciicast", DateStart: cfg.Timestamp.UTC()}}
	if err := w.open(""); err != nil {
		s.close()
		return nil, err
	}
	return w, nil
}

func (w *PartWriter) path() string {
	return filepath.Join(w.dir, w.manifest.PartName(len(w.manifest.Files)))
}

func (w *PartWriter) open(snapshot string) error {
	path := w.path()
	f, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	var dst io.Writer = f
	if w.wrap != nil {
		dst = w.wrap(f)
	}
	gz := gzip.NewWriter(dst)
	h := w.header
	h.Timestamp = w.manifest.DateStart.Add(time.Duration(w.start * float64(time.Second))).Unix()
	if err = json.NewEncoder(gz).Encode(h); err == nil && snapshot != "" {
		err = json.NewEncoder(gz).Encode([3]any{0, "o", snapshot})
	}
	if err == nil {
		err = gz.Flush()
	}
	if err == nil {
		err = os.Rename(path+".tmp", path+".open")
	}
	if err == nil {
		var dir *os.File
		if dir, err = os.Open(w.dir); err == nil {
			err = errors.Join(dir.Sync(), dir.Close())
		}
	}
	if err != nil {
		_ = f.Close()
		_ = os.Remove(path + ".tmp")
		return err
	}
	w.file, w.gz = f, gz
	w.used = 0
	return nil
}

func (w *PartWriter) seal(end float64) error {
	path := w.path()
	err := errors.Join(w.gz.Close(), w.file.Sync(), w.file.Close())
	w.file = nil
	if err != nil {
		return err
	}
	if err = os.Rename(path+".open", path); err != nil {
		return err
	}
	return w.manifest.Add(w.dir, int64(math.Round(w.start*1000)), int64(math.Round(end*1000)))
}

func outputChunkSize(data []byte) int {
	if len(data) <= 64<<10 {
		return len(data)
	}
	end := 64 << 10
	for end > 0 && !utf8.RuneStart(data[end]) {
		end--
	}
	if end == 0 {
		return 64 << 10
	}
	return end
}

func (w *PartWriter) WriteOutput(at time.Time, data []byte) error {
	if w.err != nil {
		return w.err
	}
	if w.file == nil {
		return os.ErrClosed
	}
	elapsed := max(w.last, at.Sub(w.manifest.DateStart).Seconds())
	for len(data) > 0 {
		n := outputChunkSize(data)
		if w.err = w.writeEvent(elapsed, string(data[:n])); w.err != nil {
			return w.err
		}
		data = data[n:]
	}
	// Leave complete events recoverable even when the process exits without Close.
	w.err = w.gz.Flush()
	return w.err
}

func (w *PartWriter) writeEvent(at float64, data string) error {
	if w.used >= w.limit && w.screen.parser.State() == parser.GroundState && len(w.manifest.Files) < replay.MaxParts-1 {
		snapshot, err := w.screen.snapshot()
		if err != nil {
			return err
		}
		if at > w.last {
			if err := json.NewEncoder(w.gz).Encode([3]any{at - w.start, "o", ""}); err != nil {
				return err
			}
		}
		if err := w.seal(at); err != nil {
			return err
		}
		w.start = at
		if err := w.open(snapshot); err != nil {
			return err
		}
	}
	row, err := json.Marshal([3]any{at - w.start, "o", data})
	if err != nil {
		return err
	}
	n, err := w.gz.Write(append(row, '\n'))
	if err != nil {
		return err
	}
	w.used += n
	w.last = at
	return w.screen.write(data)
}

func (w *PartWriter) Sync() error {
	if w.err != nil {
		return w.err
	}
	if w.file == nil {
		return os.ErrClosed
	}
	return w.file.Sync()
}

func (w *PartWriter) Close() error {
	if w.screen == nil {
		return w.err
	}
	w.screen.close()
	w.screen = nil
	if w.err != nil {
		if w.file != nil {
			_ = w.file.Close()
			w.file = nil
		}
		return w.err
	}
	w.err = w.seal(w.last)
	if w.err == nil {
		w.err = w.manifest.Commit(w.dir)
	}
	return w.err
}
