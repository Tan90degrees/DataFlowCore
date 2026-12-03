package executor

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

func httpEndpoint(params model.Object, key string, required bool) (string, error) {
	value, exists := params[key]
	if !exists && !required {
		return "", nil
	}
	endpoint, ok := value.(string)
	if !ok {
		return "", model.Invalid(key + " must be an HTTP(S) URL")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Fragment != "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return "", model.Invalid(key + " must be an HTTP(S) URL without credentials")
	}
	return endpoint, nil
}

type inference struct {
	runtime                              *Runtime
	ocrURL, ocrModel, prompt, ocrProfile string
	embedURL, embedModel, embedProfile   string
}

func inferenceConfig(in Input) (inference, error) {
	p := in.Parameters
	result := inference{runtime: in.Runtime}
	var err error
	result.ocrURL, err = httpEndpoint(p, "ocr_url", true)
	if err != nil {
		return result, err
	}
	result.embedURL, err = httpEndpoint(p, "embedding_url", false)
	if err != nil {
		return result, err
	}
	result.ocrModel, err = stringParameter(p, "ocr_model", "", false)
	if err != nil {
		return result, err
	}
	result.prompt, err = stringParameter(p, "ocr_prompt", "OCR:", true)
	if err != nil {
		return result, err
	}
	result.ocrProfile, err = stringParameter(p, "ocr_profile", "", true)
	if err != nil {
		return result, err
	}
	result.embedModel, err = stringParameter(p, "embedding_model", "", result.embedURL != "")
	if err != nil {
		return result, err
	}
	profile := result.embedModel
	if profile == "" {
		profile = "fixture-sha256-v1"
	}
	result.embedProfile, err = stringParameter(p, "embedding_profile", profile, true)
	return result, err
}

func (r *Runtime) infer(ctx context.Context, address, contentType, token string, data []byte, limit int64, embedding bool, dst any) error {
	gate := r.Requests
	if embedding {
		gate = r.EmbedRequests
	}
	if err := gate.Acquire(ctx, 1); err != nil {
		return err
	}
	defer gate.Release(1)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept-Encoding", "identity")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := r.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		msg := fmt.Sprintf("inference returned HTTP %d", res.StatusCode)
		if res.StatusCode < 500 && res.StatusCode != 429 && res.StatusCode != 408 {
			return PermanentError(msg)
		}
		return fmt.Errorf("%s", msg)
	}
	body, err := CopyLimited(res.Body, limit)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(body, dst); err != nil {
		return PermanentError("invalid inference JSON response")
	}
	return nil
}

func (i inference) recognize(ctx context.Context, data []byte) (string, error) {
	token := os.Getenv("DATAFLOW_OCR_API_KEY")
	if i.ocrModel != "" {
		image := "data:image/png;base64," + base64.StdEncoding.EncodeToString(data)
		payload, err := json.Marshal(model.Object{"model": i.ocrModel, "messages": []model.Object{{"role": "user", "content": []model.Object{{"type": "text", "text": i.prompt}, {"type": "image_url", "image_url": model.Object{"url": image}}}}}})
		if err != nil {
			return "", err
		}
		var result struct {
			Choices []struct{ Message struct{ Content *string } }
		}
		if err = i.runtime.infer(ctx, i.ocrURL, "application/json", token, payload, 1<<20, false, &result); err != nil {
			return "", err
		}
		if len(result.Choices) == 0 || result.Choices[0].Message.Content == nil {
			return "", PermanentError("invalid OCR text in response")
		}
		return *result.Choices[0].Message.Content, nil
	}
	var result struct{ Text *string }
	if err := i.runtime.infer(ctx, i.ocrURL, "image/png", token, data, 1<<20, false, &result); err != nil {
		return "", err
	}
	if result.Text == nil {
		return "", PermanentError("invalid OCR text in response")
	}
	return *result.Text, nil
}

func (i inference) embeddings(ctx context.Context, texts []string) ([][]float64, error) {
	vectors := make([][]float64, len(texts))
	if i.embedURL == "" {
		for j, text := range texts {
			vectors[j] = fixtureVector(text)
		}
		return vectors, nil
	}
	data, err := json.Marshal(model.Object{"model": i.embedModel, "input": texts})
	if err != nil {
		return nil, err
	}
	var result struct {
		Data []struct {
			Index     *int
			Embedding []*float64
		}
	}
	if err = i.runtime.infer(ctx, i.embedURL, "application/json", os.Getenv("DATAFLOW_EMBEDDING_API_KEY"), data, 2<<20, true, &result); err != nil {
		return nil, err
	}
	if len(result.Data) != len(texts) {
		return nil, PermanentError("missing embeddings in response")
	}
	dimensions := 0
	for _, row := range result.Data {
		if row.Index == nil || *row.Index < 0 || *row.Index >= len(vectors) || vectors[*row.Index] != nil || len(row.Embedding) < 1 || len(row.Embedding) > 4096 {
			return nil, PermanentError("invalid embedding batch response")
		}
		values := make([]float64, len(row.Embedding))
		for j, value := range row.Embedding {
			if value == nil || math.IsNaN(*value) || math.IsInf(*value, 0) {
				return nil, PermanentError("invalid embedding vector")
			}
			values[j] = *value
		}
		if dimensions != 0 && len(values) != dimensions {
			return nil, PermanentError("embedding dimension changed within the batch")
		}
		dimensions = len(values)
		vectors[*row.Index] = values
	}
	return vectors, nil
}
