package asciinema

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/jumpserver/koko/pkg/replay"
)

var recoverySlots = make(chan struct{}, 2)

func rowTime(row []byte) (float64, error) {
	row = bytes.TrimSpace(row)
	i := bytes.IndexByte(row, ',')
	if i < 2 || row[0] != '[' {
		return 0, errors.New("invalid cast event")
	}
	at, err := strconv.ParseFloat(string(bytes.TrimSpace(row[1:i])), 64)
	if err != nil || at < 0 || math.IsNaN(at) || math.IsInf(at, 0) {
		return 0, errors.New("invalid cast event time")
	}
	return at, nil
}

// RecoverParts rebuilds a missing manifest. Sealed files are read-only.
// Only the last in-progress gzip stream can have a torn event or missing footer.
func RecoverParts(dir string) error {
	recoverySlots <- struct{}{}
	defer func() { <-recoverySlots }()
	m := replay.Manifest{ID: filepath.Base(dir), Type: "asciicast"}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	names := make(map[string]bool)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".part.cast.gz") || strings.HasSuffix(e.Name(), ".part.cast.gz.open") {
			names[strings.TrimSuffix(e.Name(), ".open")] = true
		}
	}
	count := len(names)
	if count == 0 || count > replay.MaxParts {
		return errors.New("invalid number of cast parts")
	}
	var start float64
	for i := 0; i < count; i++ {
		path := filepath.Join(dir, m.PartName(i))
		_, err := os.Stat(path)
		open := errors.Is(err, os.ErrNotExist) && i == count-1
		if err != nil && !open {
			return err
		}
		h, end, err := readPart(path, open)
		if err != nil {
			return err
		}
		if i == 0 {
			m.DateStart = time.Unix(h.Timestamp, 0).UTC()
		}
		if err = m.Add(dir, int64(math.Round(start*1000)), int64(math.Round((start+end)*1000))); err != nil {
			return err
		}
		start += end
	}
	return m.Commit(dir)
}

func readPart(path string, open bool) (Header, float64, error) {
	var h Header
	source := path
	if open {
		source += ".open"
	}
	f, err := os.Open(source)
	if err != nil {
		return h, 0, err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return h, 0, err
	}
	defer gz.Close()
	var repaired *os.File
	var out *gzip.Writer
	if open {
		repaired, err = os.CreateTemp(filepath.Dir(path), ".repair-")
		if err != nil {
			return h, 0, err
		}
		defer os.Remove(repaired.Name())
		defer repaired.Close()
		out = gzip.NewWriter(repaired)
	}
	scan := bufio.NewScanner(gz)
	scan.Buffer(make([]byte, 64<<10), 64<<20)
	if !scan.Scan() {
		return h, 0, errors.Join(io.ErrUnexpectedEOF, scan.Err())
	}
	if err = json.Unmarshal(scan.Bytes(), &h); err != nil || h.Timestamp <= 0 || h.Version != version {
		return h, 0, errors.New("invalid cast header")
	}
	if open {
		if err = json.NewEncoder(out).Encode(h); err != nil {
			return h, 0, err
		}
	}
	var last float64
	for scan.Scan() {
		row := scan.Bytes()
		// ScanLines can return the torn final row before reporting unexpected EOF.
		if open && !json.Valid(row) {
			if errors.Is(scan.Err(), io.ErrUnexpectedEOF) {
				break
			}
			return h, 0, errors.New("invalid unfinished cast event")
		}
		at, err := rowTime(row)
		if err != nil {
			return h, 0, err
		}
		if open {
			if _, err = out.Write(append(row, '\n')); err != nil {
				return h, 0, err
			}
		}
		last = max(last, at)
	}
	if err = scan.Err(); err != nil && !(open && errors.Is(err, io.ErrUnexpectedEOF)) {
		return h, 0, err
	}
	if open {
		if err = errors.Join(out.Close(), repaired.Sync(), repaired.Close()); err != nil {
			return h, 0, err
		}
		if err = os.Rename(repaired.Name(), path); err != nil {
			return h, 0, err
		}
		if err = os.Remove(source); err != nil {
			return h, 0, err
		}
	}
	return h, last, nil
}
