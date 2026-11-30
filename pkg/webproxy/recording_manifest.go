package webproxy

import (
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/Eyevinn/mp4ff/mp4"
	"github.com/jumpserver/koko/pkg/replay"
)

// PrepareVideoReplay indexes one complete fast-start MP4 regardless of its size.
// Its modification time preserves the capture start across upload retries.
func PrepareVideoReplay(dir string) error {
	m := replay.Manifest{ID: filepath.Base(dir), Type: "mp4"}
	f, err := os.Open(filepath.Join(dir, m.PartName(0)))
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	m.DateStart = info.ModTime().UTC()
	// Read just the movie header. A forced close may have no client duration.
	r := io.NewSectionReader(f, 0, info.Size())
	for {
		h, err := mp4.DecodeHeader(r)
		if err != nil {
			return err
		}
		pos, _ := r.Seek(0, io.SeekCurrent)
		length := int64(h.Size) - int64(h.Hdrlen)
		if length < 0 || length > r.Size()-pos {
			return io.ErrUnexpectedEOF
		}
		switch h.Name {
		case "moov":
			r = io.NewSectionReader(r, pos, length)
		case "mvhd":
			if length > 256 {
				return errors.New("invalid MP4 movie header size")
			}
			box, err := mp4.DecodeMvhd(h, 0, r)
			if err != nil {
				return err
			}
			header := box.(*mp4.MvhdBox)
			if header.Timescale == 0 {
				return errors.New("invalid MP4 movie timescale")
			}
			duration := int64(header.Duration * 1000 / uint64(header.Timescale))
			if err = m.Add(dir, 0, duration); err != nil {
				return err
			}
			return m.Commit(dir)
		default:
			if _, err = r.Seek(length, io.SeekCurrent); err != nil {
				return err
			}
		}
	}
}
