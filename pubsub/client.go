package pubsub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/eeertekin/gcp/option"
)

const (
	defaultEndpoint = "https://pubsub.googleapis.com"
	DetectProjectID = "*detect-project-id*"
)

var ErrEmptyProjectID = errors.New("pubsub: projectID string is empty")

type Client struct {
	Retry                   RetryPolicy
	TopicAdminClient        *TopicAdminClient
	SubscriptionAdminClient *SubscriptionAdminClient

	projectID    string
	quotaProject string
	endpoint     string
	http         *http.Client
	tokens       *tokenSource
}

func NewClient(ctx context.Context, projectID string, opts ...option.ClientOption) (*Client, error) {
	var s option.Settings
	for _, o := range opts {
		o(&s)
	}
	if projectID == "" {
		return nil, ErrEmptyProjectID
	}

	hc := s.HTTPClient
	if hc == nil {
		// Pulls are long polls, so deadlines are set per request instead of on the client.
		hc = &http.Client{}
	}
	creds, err := findCredentials(ctx, s, hc)
	if err != nil {
		return nil, err
	}

	if projectID == DetectProjectID {
		projectID = creds.projectID
	}
	if projectID == "" {
		return nil, ErrEmptyProjectID
	}

	endpoint := strings.TrimSuffix(s.Endpoint, "/")
	if endpoint == "" {
		endpoint = defaultEndpoint
	} else if !strings.Contains(endpoint, "://") {
		endpoint = "https://" + endpoint
	}

	c := &Client{
		Retry:        defaultRetryPolicy(),
		projectID:    projectID,
		quotaProject: creds.quotaProject,
		endpoint:     endpoint,
		http:         hc,
		tokens:       creds.tokens,
	}
	c.TopicAdminClient = &TopicAdminClient{c: c}
	c.SubscriptionAdminClient = &SubscriptionAdminClient{c: c}
	return c, nil
}

func (c *Client) Project() string {
	return c.projectID
}

func (c *Client) Close() error {
	c.http.CloseIdleConnections()
	return nil
}

type APIError struct {
	Code    int
	Status  string
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("pubsub: Error %d: %s, %s", e.Code, e.Message, e.Status)
}

func parseAPIError(code int, data []byte) error {
	e := &APIError{Code: code, Message: strings.TrimSpace(string(data))}
	var env struct {
		Error struct {
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
	}
	if json.Unmarshal(data, &env) == nil && env.Error.Message != "" {
		e.Message = env.Error.Message
		e.Status = env.Error.Status
	}
	return e
}

func resourcePath(name string) string {
	segs := strings.Split(name, "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}

func (c *Client) url(name, verb string) string {
	u := c.endpoint + "/v1/" + resourcePath(name)
	if verb != "" {
		u += ":" + verb
	}
	return u
}

func (c *Client) call(ctx context.Context, name, verb string, in, out any) error {
	payload, err := json.Marshal(in)
	if err != nil {
		return err
	}
	u := c.url(name, verb)
	return c.retry(ctx, func() error { return c.attempt(ctx, http.MethodPost, u, payload, out) })
}

// retry runs f until it succeeds, fails permanently, the policy's attempts are
// used up, or ctx is done.
func (c *Client) retry(ctx context.Context, f func() error) error {
	delay := c.Retry.Initial
	for attempt := 1; ; attempt++ {
		err := f()
		if err == nil || !retryable(err) || attempt >= c.Retry.MaxAttempts || ctx.Err() != nil {
			return err
		}
		if sleep(ctx, jitter(delay)) != nil {
			return err
		}
		delay = c.Retry.next(delay)
	}
}

func (c *Client) attempt(ctx context.Context, method, u string, payload []byte, out any) error {
	var body io.Reader
	if payload != nil {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return err
	}
	token, err := c.tokens.Token(ctx)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.quotaProject != "" {
		req.Header.Set("X-Goog-User-Project", c.quotaProject)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return &transportError{err: err}
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return &transportError{err: err}
	}
	if resp.StatusCode >= 300 {
		return parseAPIError(resp.StatusCode, data)
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}
