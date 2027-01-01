package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Client struct {
	BaseURL string
	PAT     string
	HTTP    *http.Client
}

func NewClient(baseURL, pat string) (*Client, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
		return nil, errors.New("hub URL must be an absolute HTTP URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" || pat == "" {
		return nil, errors.New("hub URL and PAT are required")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return &Client{BaseURL: strings.TrimRight(parsed.String(), "/"), PAT: pat, HTTP: &http.Client{Timeout: 35 * time.Second}}, nil
}

func (client *Client) JSON(ctx context.Context, method, path string, input, output any) error {
	var body io.Reader
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, client.BaseURL+path, body)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+client.PAT)
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.HTTP.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		return fmt.Errorf("hub request failed with HTTP %d", response.StatusCode)
	}
	if output == nil {
		_, _ = io.Copy(io.Discard, response.Body)
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(output); err != nil {
		return fmt.Errorf("decode hub response: %w", err)
	}
	return nil
}

func (client *Client) Upload(ctx context.Context, mediaType string, source []byte, output any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, client.BaseURL+"/v1/blobs", bytes.NewReader(source))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+client.PAT)
	request.Header.Set("Content-Type", mediaType)
	response, err := client.HTTP.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("blob upload failed with HTTP %d", response.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(output)
}

func (client *Client) Wakeups(ctx context.Context, projectID, instanceID string, receive func(json.RawMessage) error) error {
	path := "/v1/agents/wakeups?project_id=" + url.QueryEscape(projectID) + "&instance_id=" + url.QueryEscape(instanceID)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, client.BaseURL+path, nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+client.PAT)
	request.Header.Set("Accept", "text/event-stream")
	streamClient := *client.HTTP
	streamClient.Timeout = 0
	response, err := streamClient.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("wake-up subscription failed with HTTP %d", response.StatusCode)
	}
	return readEvents(ctx, response.Body, receive)
}

func readEvents(ctx context.Context, source io.Reader, receive func(json.RawMessage) error) error {
	scanner := bufio.NewScanner(source)
	scanner.Buffer(make([]byte, 1024), 1<<20)
	var data strings.Builder
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line := scanner.Text()
		if line == "" {
			if data.Len() > 0 {
				if err := receive(json.RawMessage(data.String())); err != nil {
					return err
				}
				data.Reset()
			}
			continue
		}
		if value, found := strings.CutPrefix(line, "data: "); found {
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(value)
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return errors.New("wake-up stream ended")
}

func wait(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
