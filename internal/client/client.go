package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

type Client struct {
	URL  string
	HTTP *http.Client
}

func (c Client) Request(ctx context.Context, method, path, key string, input, out any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, body)
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(res.Body, 48<<20))
	if res.StatusCode >= 300 {
		var failure struct{ Error string }
		if decoder.Decode(&failure) != nil || failure.Error == "" {
			failure.Error = fmt.Sprintf("HTTP %d", res.StatusCode)
		}
		return &model.Fault{Status: res.StatusCode, Message: failure.Error}
	}
	if out == nil {
		_, err = io.Copy(io.Discard, io.LimitReader(res.Body, 48<<20))
		return err
	}
	return decoder.Decode(out)
}
