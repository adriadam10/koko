package koko

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/jumpserver-dev/sdk-go/service"
	"github.com/jumpserver/koko/pkg/asciinema"
	"github.com/jumpserver/koko/pkg/proxy/recorderstorage"
)

func TestRecoverCastUploadRetriesBundleAsV5(t *testing.T) {
	const id = "01234567-89ab-4cde-8fab-0123456789ab"
	dir := filepath.Join(t.TempDir(), id)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	start := time.Unix(123, 0)
	writer, err := asciinema.NewPartWriter(dir, 1024, nil, asciinema.WithTimestamp(start))
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.WriteOutput(start, []byte("ready")); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate an interruption between sealing the last part and committing the manifest.
	if err = os.Remove(filepath.Join(dir, id+".replay.json")); err != nil {
		t.Fatal(err)
	}
	var uploads []string
	core := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			file, header, err := r.FormFile("file")
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			file.Close()
			if r.FormValue("version") != "5" {
				t.Errorf("upload version %s", r.FormValue("version"))
			}
			uploads = append(uploads, header.Filename)
			if len(uploads) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		fmt.Fprint(w, "{}")
	}))
	defer core.Close()
	client, err := service.NewAuthJMService(service.JMSCoreHost(core.URL))
	if err != nil {
		t.Fatal(err)
	}
	backend := recorderstorage.ServerStorage{JmsService: client, StorageType: "server"}
	if err := recoverReplayBundle(client, backend, dir); err == nil {
		t.Fatal("failed part upload was marked complete")
	}
	if err := recoverReplayBundle(client, backend, dir); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(uploads, []string{id + ".0.part.cast.gz", id + ".0.part.cast.gz", id + ".replay.json"}) {
		t.Fatal(uploads)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("acknowledged bundle was not cleaned up", err)
	}
}
