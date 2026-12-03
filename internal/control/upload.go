package control

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

type UploadConfig struct {
	Dir               string
	MaxBytes, MinFree int64
	Concurrency       int
	Timeout           time.Duration
}

type upload struct {
	ID       string  `json:"id"`
	Filename string  `json:"filename"`
	Size     int64   `json:"size_bytes"`
	SHA      string  `json:"input_sha256"`
	Created  float64 `json:"created_at"`
	Path     string  `json:"input_path,omitempty"`
}

func validName(name string) bool {
	return name != "" && name != "." && name != ".." && len(name) <= 255 && utf8.ValidString(name) && strings.IndexFunc(name, func(r rune) bool { return r == '/' || r == '\\' || r < 32 || r == 127 }) < 0
}

func (s *Server) uploaded(key string) (upload, error) {
	var u upload
	folder, err := model.UnderRoot(s.uploadRoot, model.Digest([]byte(key)))
	if err != nil {
		return u, err
	}
	path, err := model.UnderRoot(folder, "metadata.json")
	if err != nil {
		return u, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return u, model.Missing("upload has not completed")
	}
	if err != nil {
		return u, err
	}
	if err = json.Unmarshal(data, &u); err != nil {
		return u, err
	}
	if !validName(u.Filename) {
		return u, model.Invalid("invalid saved filename")
	}
	u.Path, err = model.UnderRoot(folder, filepath.Join("source", u.Filename))
	if err != nil {
		return u, err
	}
	st, err := os.Stat(u.Path)
	if err != nil {
		return u, err
	}
	if !st.Mode().IsRegular() || st.Size() != u.Size {
		return u, &model.Fault{Status: 503, Message: "uploaded source is missing or changed"}
	}
	return u, nil
}

func (s *Server) receive(w http.ResponseWriter, r *http.Request) (u upload, status int, err error) {
	key, err := requestKey(r)
	if err != nil {
		return u, 0, err
	}
	names := r.URL.Query()["filename"]
	if len(names) != 1 || !validName(names[0]) {
		return u, 0, model.Invalid("provide a valid filename basename")
	}
	if r.Header.Get("Content-Type") != "application/octet-stream" {
		return u, 0, &model.Fault{Status: 415, Message: "expected application/octet-stream"}
	}
	size := r.ContentLength
	name := names[0]
	if size < 0 {
		return u, 0, &model.Fault{Status: 411, Message: "upload Content-Length is required"}
	}
	if s.upload.MaxBytes == 0 {
		return u, 0, &model.Fault{Status: 403, Message: "file uploads are disabled"}
	}
	if size > s.upload.MaxBytes {
		return u, 0, &model.Fault{Status: 413, Message: "file exceeds upload limit"}
	}
	s.uploadMu.Lock()
	err = s.admitUpload(r, key, size)
	s.uploadMu.Unlock()
	if err != nil {
		return u, 0, err
	}
	defer func() { s.uploadMu.Lock(); delete(s.uploads, key); s.uploadMu.Unlock() }()

	old, err := s.uploaded(key)
	existing := err == nil
	if err != nil && model.Status(err) != 404 {
		return u, 0, err
	}
	if existing && (old.Size != size || old.Filename != name) {
		return u, 0, model.Conflict("idempotency key reused with a different file")
	}
	deadline := time.Now().Add(s.upload.Timeout)
	rc := http.NewResponseController(w)
	rc.SetReadDeadline(deadline)
	defer rc.SetReadDeadline(time.Time{})
	hash := sha256.New()
	var dest io.Writer = hash
	var file *os.File
	var stage string
	if !existing {
		stage, err = os.MkdirTemp(filepath.Join(s.uploadRoot, ".staging"), "upload-")
		if err != nil {
			return u, 0, err
		}
		defer os.RemoveAll(stage)
		if err = os.Mkdir(filepath.Join(stage, "source"), 0750); err != nil {
			return u, 0, err
		}
		file, err = os.OpenFile(filepath.Join(stage, "source", name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0440)
		if err != nil {
			return u, 0, err
		}
		defer file.Close()
		dest = io.MultiWriter(file, hash)
	}
	if _, err = io.CopyN(dest, r.Body, size); err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return u, 0, &model.Fault{Status: 408, Message: "upload timed out"}
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return u, 0, model.Invalid("incomplete upload")
		}
		return u, 0, err
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	if existing {
		if digest != old.SHA {
			return u, 0, model.Conflict("idempotency key reused with different file bytes")
		}
		return old, 200, nil
	}
	if err = file.Sync(); err != nil {
		return u, 0, err
	}
	if err = file.Close(); err != nil {
		return u, 0, err
	}
	u = upload{ID: model.Digest([]byte(key)), Filename: name, Size: size, SHA: digest, Created: float64(time.Now().UnixNano()) / 1e9}
	meta, err := os.OpenFile(filepath.Join(stage, "metadata.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0640)
	if err != nil {
		return u, 0, err
	}
	err = json.NewEncoder(meta).Encode(u)
	if err == nil {
		err = meta.Sync()
	}
	closeErr := meta.Close()
	if err != nil {
		return u, 0, err
	}
	if closeErr != nil {
		return u, 0, closeErr
	}
	for _, dir := range []string{filepath.Join(stage, "source"), stage} {
		if err = syncDir(dir); err != nil {
			return u, 0, err
		}
	}
	if time.Now().After(deadline) {
		return u, 0, &model.Fault{Status: 408, Message: "upload timed out"}
	}
	final := filepath.Join(s.uploadRoot, u.ID)
	if err = os.Rename(stage, final); err != nil {
		return u, 0, err
	}
	if err = syncDir(s.uploadRoot); err != nil {
		return u, 0, err
	}
	u.Path = filepath.Join(final, "source", name)
	return u, 201, nil
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (s *Server) admitUpload(r *http.Request, key string, size int64) error {
	stop, err := s.store.Paused(r.Context())
	if err != nil {
		return err
	}
	if stop {
		return &model.Fault{Status: 503, Message: "new uploads are paused"}
	}
	if _, found := s.uploads[key]; found {
		return model.Conflict("upload with this key is still in progress")
	}
	if len(s.uploads) >= s.upload.Concurrency {
		return &model.Fault{Status: 429, Message: "upload slots are busy"}
	}
	var disk syscall.Statfs_t
	if err = syscall.Statfs(s.uploadRoot, &disk); err != nil {
		return err
	}
	needed := s.upload.MinFree + size
	for _, remaining := range s.uploads {
		needed += remaining
	}
	if uint64(needed) > disk.Bavail*uint64(disk.Bsize) {
		return &model.Fault{Status: 507, Message: "insufficient free upload storage"}
	}
	s.uploads[key] = size
	return nil
}
