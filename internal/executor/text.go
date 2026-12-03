package executor

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"unicode"
	"unicode/utf8"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

func textParse(ctx context.Context, in Input, _ map[string]model.Object) (model.Object, error) {
	source, err := os.Open(in.Path)
	if err != nil {
		return nil, err
	}
	defer source.Close()
	path := filepath.Join(in.Output, "document.txt")
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	out := bufio.NewWriter(file)
	reader := bufio.NewReader(source)
	count := 0
	for {
		if count%32768 == 0 {
			if err = ctx.Err(); err != nil {
				return nil, err
			}
		}
		r, n, err := reader.ReadRune()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if r == utf8.RuneError && n == 1 {
			return nil, PermanentError("reference parser requires UTF-8")
		}
		if _, err = out.WriteRune(r); err != nil {
			return nil, err
		}
		count++
	}
	if count == 0 {
		return nil, PermanentError("empty document")
	}
	in.Report(count, count, "parsed characters")
	return model.Object{"path": path, "characters": count}, out.Flush()
}

type textRecord struct {
	Index  int       `json:"index"`
	Offset int       `json:"offset"`
	Text   string    `json:"text"`
	Vector []float64 `json:"vector,omitempty"`
}
type textDetails struct {
	Path       string `json:"path"`
	Characters int    `json:"characters"`
	Count      int    `json:"count"`
	Size       int    `json:"chunk_size"`
	Overlap    int    `json:"overlap"`
	Profile    string `json:"embedding_profile"`
	Rounds     int    `json:"cpu_rounds"`
}

func textSource(deps map[string]model.Object, key string) (textDetails, error) {
	var details textDetails
	value, ok := deps[key]
	if !ok {
		return details, PermanentError("missing input " + key)
	}
	details.Path, _ = value["path"].(string)
	details.Characters, _ = value["characters"].(int)
	details.Count, _ = value["count"].(int)
	details.Size, _ = value["chunk_size"].(int)
	details.Overlap, _ = value["overlap"].(int)
	details.Profile, _ = value["embedding_profile"].(string)
	details.Rounds, _ = value["cpu_rounds"].(int)
	if details.Path == "" {
		return details, PermanentError("input has no artifact path: " + key)
	}
	return details, nil
}

func textChunk(ctx context.Context, in Input, deps map[string]model.Object) (model.Object, error) {
	spec, err := textSource(deps, "parse")
	if err != nil {
		return nil, err
	}
	size, err := intParameter(in.Parameters, "chunk_size", 512, 16, 32768)
	if err != nil {
		return nil, err
	}
	fallback := min(32, size-1)
	overlap, err := intParameter(in.Parameters, "overlap", fallback, 0, size-1)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(spec.Path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	path := filepath.Join(in.Output, "chunks.jsonl")
	out, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	defer out.Close()
	reader := bufio.NewReader(file)
	writer := bufio.NewWriter(out)
	encoder := json.NewEncoder(writer)
	count, offset := 0, 0
	window := make([]rune, 0, size)
	for offset < spec.Characters {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		for len(window) < size {
			value, _, err := reader.ReadRune()
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, err
			}
			window = append(window, value)
		}
		if len(window) == 0 {
			return nil, PermanentError("parsed document ended early")
		}
		if err = encoder.Encode(textRecord{Index: count, Offset: offset, Text: string(window)}); err != nil {
			return nil, err
		}
		count++
		if offset+len(window) >= spec.Characters {
			break
		}
		copy(window, window[size-overlap:])
		window = window[:overlap]
		offset += size - overlap
	}
	if err = writer.Flush(); err != nil {
		return nil, err
	}
	in.Report(count, count, "document chunks")
	return model.Object{"path": path, "count": count, "chunk_size": size, "overlap": overlap}, nil
}
func textStatistics(ctx context.Context, in Input, deps map[string]model.Object) (model.Object, error) {
	spec, err := textSource(deps, "parse")
	if err != nil {
		return nil, err
	}
	file, err := os.Open(spec.Path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	lines, words := 0, 0
	var last rune
	inWord := false
	for {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		r, _, err := reader.ReadRune()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if r == '\n' {
			lines++
		}
		last = r
		space := unicode.IsSpace(r)
		if !space && !inWord {
			words++
		}
		inWord = !space
	}
	if last != '\n' {
		lines++
	}
	return model.Object{"lines": lines, "words": words, "characters": spec.Characters}, nil
}
func roundVector(text string, rounds int) []float64 {
	if rounds == 0 {
		return fixtureVector(text)
	}
	hash := sha256.Sum256([]byte(text))
	var state [32]uint32
	for j, v := range hash {
		state[j] = uint32(v)
	}
	for range rounds {
		for j, v := range state {
			state[j] = v*1664525 + uint32(j) + 1013904223
		}
	}
	vector := make([]float64, 32)
	norm := 0.0
	for j, v := range state {
		vector[j] = float64(int(v%257)-128) / 128
		norm += vector[j] * vector[j]
	}
	if norm != 0 {
		for j, v := range vector {
			vector[j] = v / math.Sqrt(norm)
		}
	}
	return vector
}
func textEmbed(ctx context.Context, in Input, deps map[string]model.Object) (model.Object, error) {
	spec, err := textSource(deps, "chunk")
	if err != nil {
		return nil, err
	}
	endpoint, err := httpEndpoint(in.Parameters, "embedding_url", false)
	if err != nil {
		return nil, err
	}
	profile, err := stringParameter(in.Parameters, "embedding_profile", "fixture-sha256-v1", true)
	if err != nil {
		return nil, err
	}
	rounds, err := intParameter(in.Parameters, "cpu_rounds", 0, 0, 1_000_000)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(spec.Path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	path := filepath.Join(in.Output, "vectors.jsonl")
	out, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	defer out.Close()
	decoder, encoder := json.NewDecoder(bufio.NewReader(file)), json.NewEncoder(out)
	for j := 0; j < spec.Count; j++ {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		var item textRecord
		if err = decoder.Decode(&item); err != nil {
			return nil, err
		}
		if endpoint == "" {
			item.Vector = roundVector(item.Text, rounds)
		} else {
			payload, _ := json.Marshal(model.Object{"text": item.Text})
			var response struct{ Vector []*float64 }
			if err = in.Runtime.infer(ctx, endpoint, "application/json", os.Getenv("DATAFLOW_EMBEDDING_API_KEY"), payload, 1_000_000, true, &response); err != nil {
				return nil, err
			}
			if len(response.Vector) < 1 || len(response.Vector) > 4096 {
				return nil, PermanentError("invalid embedding vector")
			}
			item.Vector = make([]float64, len(response.Vector))
			for i, value := range response.Vector {
				if value == nil || math.IsInf(*value, 0) || math.IsNaN(*value) {
					return nil, PermanentError("invalid embedding vector")
				}
				item.Vector[i] = *value
			}
		}
		if err = encoder.Encode(item); err != nil {
			return nil, err
		}
		in.Report(j+1, spec.Count, "embedded chunks")
	}
	return model.Object{"path": path, "count": spec.Count, "chunk_size": spec.Size, "overlap": spec.Overlap, "embedding_profile": profile, "cpu_rounds": rounds}, nil
}
func textIndex(ctx context.Context, in Input, deps map[string]model.Object) (model.Object, error) {
	spec, err := textSource(deps, "embed")
	if err != nil {
		return nil, err
	}
	document, err := stringParameter(in.Parameters, "document_id", in.Path, true)
	if err != nil {
		return nil, err
	}
	name, err := stringParameter(in.Parameters, "index_path", "index.sqlite", true)
	if err != nil {
		return nil, err
	}
	path, err := model.UnderRoot(in.Root, name)
	if err != nil {
		return nil, err
	}
	version, err := model.Fingerprint(model.Object{"input_sha256": in.SHA, "chunk_size": spec.Size, "overlap": spec.Overlap, "embedding_profile": spec.Profile, "cpu_rounds": spec.Rounds})
	if err != nil {
		return nil, err
	}
	dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: "_busy_timeout=5000&_txlock=immediate"}).String()
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS chunks (document TEXT, version TEXT, ordinal INTEGER, payload TEXT NOT NULL, PRIMARY KEY(document,version,ordinal))"); err != nil {
		return nil, err
	}
	file, err := os.Open(spec.Path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	decoder := json.NewDecoder(bufio.NewReader(file))
	for j := 0; j < spec.Count; j++ {
		var value textRecord
		if err = decoder.Decode(&value); err != nil {
			return nil, err
		}
		var old string
		err = tx.QueryRowContext(ctx, "SELECT payload FROM chunks WHERE document=? AND version=? AND ordinal=?", document, version, value.Index).Scan(&old)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			raw, err := json.Marshal(value)
			if err != nil {
				return nil, err
			}
			if _, err = tx.ExecContext(ctx, "INSERT INTO chunks VALUES (?,?,?,?)", document, version, value.Index, string(raw)); err != nil {
				return nil, err
			}
		case err != nil:
			return nil, err
		default:
			var existing textRecord
			if json.Unmarshal([]byte(old), &existing) != nil || existing.Text != value.Text || existing.Offset != value.Offset || len(existing.Vector) != len(value.Vector) {
				return nil, PermanentError("index version conflict")
			}
			for i, v := range value.Vector {
				if math.Abs(existing.Vector[i]-v) > 1e-12 {
					return nil, PermanentError("index version conflict")
				}
			}
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return model.Object{"document_id": document, "version": version, "input_sha256": in.SHA, "chunks": spec.Count, "statistics": deps["stats"]}, nil
}
