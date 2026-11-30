package core

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/jumpserver/koko/pkg/asciinema"
	"github.com/jumpserver/koko/pkg/config"
	"github.com/jumpserver/koko/pkg/replay"
)

// Replay contains the SQL and the masked result content supplied by the
// execution owner. Command audit retains its separate status summary.
type replayStore struct {
	dir      string
	mu       sync.Mutex
	transfer *replayTransfer // accessed only by the serialized outbox flush
}

type grantReplay struct {
	key    replayKey
	writer *asciinema.PartWriter
}

var replaySessionID = regexp.MustCompile(`^[a-zA-Z0-9-]{1,64}$`)

func newReplayStore(dir string) (*replayStore, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("invalid_replay_directory")
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return nil, err
	}
	return &replayStore{dir: dir}, nil
}

func replayStart(g *Grant) time.Time {
	if g.session != nil && !g.session.DateStart.IsZero() {
		return g.session.DateStart.Time
	}
	return g.created
}

func isReplayDay(name string) bool {
	_, err := time.Parse(time.DateOnly, name)
	return err == nil
}

func (k replayKey) isArchive() bool { return k.Path == k.SessionID+".cast.gz" }

// Validate persisted paths before opening or removing them. A date bucket
// itself must never be treated as an undated session directory.
func (k replayKey) diskPath(root string) (string, error) {
	if !replaySessionID.MatchString(k.SessionID) {
		return "", errors.New("invalid_replay_session_id")
	}
	if k.isArchive() || (k.Path == k.SessionID && !isReplayDay(k.Path)) {
		return filepath.Join(root, k.Path), nil
	}
	day, id, ok := strings.Cut(k.Path, "/")
	if !ok || !isReplayDay(day) || id != k.SessionID {
		return "", errors.New("invalid_replay_path")
	}
	parent := filepath.Join(root, day)
	info, err := os.Lstat(parent)
	if err == nil && !info.IsDir() {
		return "", errors.New("invalid_replay_date_directory")
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return filepath.Join(parent, id), nil
}

func (r *replayStore) start(g *Grant) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	start := replayStart(g)
	key := replayKey{SessionID: g.ID, Path: start.UTC().Format(time.DateOnly) + "/" + g.ID}
	dir, err := key.diskPath(r.dir)
	if err != nil {
		return err
	}
	dayDir := filepath.Dir(dir)
	if err := os.MkdirAll(dayDir, 0700); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	if err := replay.SaveSessionLabels(dir, g.session); err != nil {
		_ = os.RemoveAll(dir)
		return err
	}
	writer, err := asciinema.NewPartWriter(dir, config.GetConf().ReplayMaxSize, nil,
		asciinema.WithTimestamp(start), asciinema.WithWidth(160),
		asciinema.WithTitle("Chen SQL session"), asciinema.WithEnvShell("sql"))
	if err != nil {
		_ = os.RemoveAll(dir)
		return err
	}
	g.replay = &grantReplay{key: key, writer: writer}
	return errors.Join(writer.Sync(), syncDirectory(dayDir), syncDirectory(r.dir))
}

func (r *replayStore) record(g *Grant, input, output string, at time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !replaySessionID.MatchString(g.ID) {
		return errors.New("invalid_replay_session_id")
	}
	if g.replay == nil || g.replay.writer == nil {
		return errors.New("replay journal is closed")
	}
	writer := g.replay.writer
	text := fmt.Sprintf("[Input]\r\n%s\r\n[Output]\r\n%s\r\n", input, output)
	text = strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\n", "\r\n")
	if err := writer.WriteOutput(at, []byte(text)); err != nil {
		return err
	}
	return writer.Sync()
}

func (r *replayStore) finish(g *Grant) (*replayRequest, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g.replay == nil {
		return nil, nil
	}
	if w := g.replay.writer; w != nil {
		g.replay.writer = nil
		if err := w.Close(); err != nil {
			return nil, err
		}
	}
	return &replayRequest{replayKey: g.replay.key}, nil
}

// Pre-V5 recordings use one flat archive. Prefer the existing gzip bytes;
// an interrupted legacy session may still need its original compression step.
func (r *replayStore) legacyArchive(id string) (string, error) {
	path := filepath.Join(r.dir, id+".cast")
	archive := path + ".gz"
	if _, err := os.Stat(archive); !errors.Is(err, os.ErrNotExist) {
		return archive, err
	}
	src, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer src.Close()
	dst, err := os.CreateTemp(r.dir, ".compress-")
	if err != nil {
		return "", err
	}
	defer os.Remove(dst.Name())
	w := gzip.NewWriter(dst)
	_, copyErr := io.Copy(w, src)
	if err := errors.Join(copyErr, w.Close(), dst.Sync(), dst.Close()); err != nil {
		return "", err
	}
	if err := os.Rename(dst.Name(), archive); err != nil {
		return "", err
	}
	return archive, syncDirectory(r.dir)
}

func (r *replayStore) prepare(key replayKey) (string, error) {
	dir, err := key.diskPath(r.dir)
	if err != nil {
		return "", err
	}
	if key.isArchive() {
		return r.legacyArchive(key.SessionID)
	}
	if _, err := os.Stat(filepath.Join(dir, key.SessionID+".replay.json")); !errors.Is(err, os.ErrNotExist) {
		return dir, err
	}
	return dir, asciinema.RecoverParts(dir)
}

// Older outbox entries recorded only a session ID. They may own an undated V5
// directory instead of a flat archive, but never a dated recording.
func (r *replayStore) resolveOldRequest(req *replayRequest) error {
	id := req.SessionID
	req.Path = id + ".cast.gz"
	archive, err := req.diskPath(r.dir)
	if err != nil {
		return err
	}
	for _, file := range []string{archive, strings.TrimSuffix(archive, ".gz")} {
		if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if !isReplayDay(id) {
		info, err := os.Lstat(filepath.Join(r.dir, id))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if info != nil && info.IsDir() {
			req.Path = id
		}
	}
	return nil
}

// Recover locally durable casts after an unclean process exit. Existing outbox
// entries own their files already; do not enqueue a second upload for them.
func (p *CoreProvider) recoverReplays() error {
	pending := map[replayKey]bool{}
	bindings := map[string]envelope{}
	entries, err := os.ReadDir(p.spool.dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		e, err := readEnvelope(filepath.Join(p.spool.dir, entry.Name()))
		if err != nil {
			return err
		}
		if e.Replay != nil {
			if e.Replay.Path == "" {
				if err := p.replays.resolveOldRequest(e.Replay); err != nil {
					return err
				}
				bindings[entry.Name()] = e
			}
			pending[e.Replay.replayKey] = true
		}
	}
	entries, err = os.ReadDir(p.replays.dir)
	if err != nil {
		return err
	}
	if err := p.spool.claimReplays(entries); err != nil {
		return err
	}
	// Bind old checkpoints only after the full queue and its ownership are verified.
	for name, e := range bindings {
		if err := p.spool.write(name, e); err != nil {
			return err
		}
	}
	enqueue := func(key replayKey) error {
		if pending[key] {
			return nil
		}
		if key.isArchive() {
			if _, err := p.replays.legacyArchive(key.SessionID); err != nil {
				return err
			}
		}
		request := &replayRequest{replayKey: key}
		if err := p.spool.put(envelope{Replay: request, Finish: &finishRequest{SessionID: key.SessionID, DateEnd: time.Now().Unix()}}); err != nil {
			return err
		}
		pending[key] = true
		return nil
	}
	for _, entry := range entries {
		name := entry.Name()
		switch {
		case entry.IsDir() && isReplayDay(name):
			sessions, err := os.ReadDir(filepath.Join(p.replays.dir, name))
			if err != nil {
				return err
			}
			for _, session := range sessions {
				if session.IsDir() && replaySessionID.MatchString(session.Name()) {
					if err := enqueue(replayKey{SessionID: session.Name(), Path: name + "/" + session.Name()}); err != nil {
						return err
					}
				}
			}
		case entry.IsDir() && replaySessionID.MatchString(name):
			if err := enqueue(replayKey{SessionID: name, Path: name}); err != nil {
				return err
			}
		case entry.Type().IsRegular() && (strings.HasSuffix(name, ".cast") || strings.HasSuffix(name, ".cast.gz")):
			id := strings.TrimSuffix(strings.TrimSuffix(name, ".gz"), ".cast")
			if !replaySessionID.MatchString(id) {
				return errors.New("invalid_replay_session_id")
			}
			if err := enqueue(replayKey{SessionID: id, Path: id + ".cast.gz"}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *replayStore) remove(key replayKey) error {
	path, err := key.diskPath(r.dir)
	if err != nil {
		return err
	}
	if key.isArchive() {
		for _, file := range []string{path, strings.TrimSuffix(path, ".gz")} {
			if err := os.Remove(file); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	} else if err := os.RemoveAll(path); err != nil {
		return err
	}
	err = syncDirectory(filepath.Dir(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
