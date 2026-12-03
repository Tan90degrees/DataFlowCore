package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

func Builtins() map[string]Operator {
	return map[string]Operator{
		"builtin:read_text": readText, "builtin:word_count": wordCount, "builtin:write_json": writeJSON, "builtin:delay": delay,
		"builtin:fail": func(context.Context, Input, map[string]model.Object) (model.Object, error) {
			return nil, PermanentError("example permanent failure")
		},
		"document:stream_pdf": streamPDF, "document:receipt": receipt,
		"dataflowcore.operators:read_text": readText, "dataflowcore.operators:word_count": wordCount, "dataflowcore.operators:write_json": writeJSON, "dataflowcore.operators:delay": delay,
		"dataflowcore.operators:fail": func(context.Context, Input, map[string]model.Object) (model.Object, error) {
			return nil, PermanentError("example permanent failure")
		},
		"dataflowcore.examples.pdf_ingestion:index_pdf": streamPDF, "dataflowcore.examples.ingestion:receipt": receipt,
		"dataflowcore.examples.ingestion:parse": textParse, "dataflowcore.examples.ingestion:chunk": textChunk,
		"dataflowcore.examples.ingestion:statistics": textStatistics, "dataflowcore.examples.ingestion:embed": textEmbed,
		"dataflowcore.examples.ingestion:index": textIndex,
	}
}

func stringParameter(p model.Object, name, fallback string, required bool) (string, error) {
	value, exists := p[name]
	if !exists && (!required || fallback != "") {
		return fallback, nil
	}
	text, ok := value.(string)
	if !ok || text == "" || len(text) > 4096 {
		return "", model.Invalid("invalid " + name)
	}
	return text, nil
}
func intParameter(p model.Object, name string, fallback, low, high int) (int, error) {
	value, ok := p[name]
	if !ok {
		return fallback, nil
	}
	n, ok := value.(float64)
	if !ok || n < float64(low) || n > float64(high) || float64(int(n)) != n {
		return 0, model.Invalid("invalid " + name)
	}
	return int(n), nil
}
func sleep(ctx context.Context, p model.Object, key string, seconds float64) error {
	if v, ok := p[key]; ok {
		var valid bool
		seconds, valid = v.(float64)
		if !valid || seconds < 0 || seconds > 604800 {
			return model.Invalid("invalid " + key)
		}
	}
	timer := time.NewTimer(model.Seconds(seconds))
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}
func readText(ctx context.Context, in Input, _ map[string]model.Object) (model.Object, error) {
	encoding, err := stringParameter(in.Parameters, "encoding", "utf-8", true)
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(encoding, "utf-8") {
		return nil, PermanentError("read_text requires UTF-8")
	}
	file, err := os.Open(in.Path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := CopyLimited(file, 255_000)
	if err != nil {
		return nil, err
	}
	if !utf8.Valid(raw) {
		return nil, PermanentError("invalid UTF-8 text")
	}
	in.Report(1, 1, "read input")
	return model.Object{"text": string(raw)}, ctx.Err()
}
func wordCount(ctx context.Context, in Input, deps map[string]model.Object) (model.Object, error) {
	source, err := sole(deps)
	if err != nil {
		return nil, err
	}
	text, ok := source["text"].(string)
	if !ok {
		return nil, PermanentError("word_count requires text")
	}
	words := strings.Fields(text)
	counts := map[string]int{}
	for _, token := range words {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		counts[token]++
	}
	in.Report(len(words), len(words), "words counted")
	return model.Object{"words": len(words), "counts": counts}, nil
}
func writeJSON(_ context.Context, in Input, deps map[string]model.Object) (model.Object, error) {
	path := filepath.Join(in.Output, in.Step+".json")
	return model.Object{"path": path}, writeValue(path, deps)
}
func delay(ctx context.Context, in Input, _ map[string]model.Object) (model.Object, error) {
	return model.Object{"delayed": true}, sleep(ctx, in.Parameters, "seconds", 1)
}
func receipt(ctx context.Context, in Input, deps map[string]model.Object) (model.Object, error) {
	if err := sleep(ctx, in.Parameters, "receipt_delay", 0); err != nil {
		return nil, err
	}
	value, err := sole(deps)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(in.Output, "receipt.json")
	if err = writeValue(path, value); err != nil {
		return nil, err
	}
	value = maps.Clone(value)
	value["path"] = path
	return value, nil
}
func writeValue(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0640)
}
func sole(deps map[string]model.Object) (model.Object, error) {
	if len(deps) != 1 {
		return nil, PermanentError("expected one input")
	}
	for _, value := range deps {
		return value, nil
	}
	return nil, fmt.Errorf("missing input")
}
