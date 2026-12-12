// Package twelvedata is a REST client for the Twelve Data API. Requests cost
// credits from a per-minute budget, so identical requests are cached and
// de-duplicated, and requests for different symbols are batched.
package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const DefaultBaseURL = "https://api.twelvedata.com"

var ErrRateLimited = errors.New("twelvedata: rate limit reached")

var ErrNoAPIKey = errors.New("twelvedata: TD_API_KEY is not set")

// APIError is an error reported by the API, either as an HTTP status or as a
// JSON body with "status":"error" (the API often answers those with HTTP 200).
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string {
	return "twelvedata: " + strconv.Itoa(e.Code) + ": " + e.Message
}

func (e *APIError) Is(target error) bool {
	return target == ErrRateLimited && e.Code == http.StatusTooManyRequests
}

// NotFound reports that the symbol, endpoint data or parameters are not available (as opposed to a transient failure).
func (e *APIError) NotFound() bool {
	return e.Code == http.StatusBadRequest || e.Code == http.StatusForbidden || e.Code == http.StatusNotFound
}

type Config struct {
	BaseURL string
	APIKey  string
	HTTP    *http.Client
	Limiter Limiter
	// TTL applies to time series and indicators, FundamentalsTTL to fundamentals.
	TTL             time.Duration
	FundamentalsTTL time.Duration
	Now             func() time.Time
}

type Client struct {
	base    string
	key     string
	http    *http.Client
	limiter Limiter
	ttl     time.Duration
	fundTTL time.Duration
	now     func() time.Time
	cache   cache
	batches batcher
}

func New(cfg Config) *Client {
	c := &Client{base: strings.TrimRight(cfg.BaseURL, "/"), key: cfg.APIKey, http: cfg.HTTP, limiter: cfg.Limiter,
		ttl: cfg.TTL, fundTTL: cfg.FundamentalsTTL, now: cfg.Now}
	if c.base == "" {
		c.base = DefaultBaseURL
	}
	if c.http == nil {
		c.http = &http.Client{Timeout: 30 * time.Second}
	}
	if c.limiter == nil {
		c.limiter = NewTokenBucket(400, 16)
	}
	if c.ttl == 0 {
		c.ttl = 5 * time.Minute
	}
	if c.fundTTL == 0 {
		c.fundTTL = time.Hour
	}
	if c.now == nil {
		c.now = time.Now
	}
	return c
}

const maxBody = 64 << 20

var apikeyParam = regexp.MustCompile(`(?i)(api_?key=)[^&\s"']*`)

func (c *Client) redact(s string) string {
	if c.key != "" {
		s = strings.ReplaceAll(s, c.key, "REDACTED")
	}
	return apikeyParam.ReplaceAllString(s, "${1}REDACTED")
}

// get performs one credit-costing request and returns the body of a successful answer. When the
// limiter tracks the API's minute, a 429 makes it wait for the next minute and the request is retried once.
func (c *Client) get(ctx context.Context, endpoint string, q url.Values) ([]byte, error) {
	if c.key == "" {
		return nil, ErrNoAPIKey
	}
	body, err := c.request(ctx, endpoint, q)
	if ex, ok := c.limiter.(Exhauster); ok && errors.Is(err, ErrRateLimited) {
		ex.Exhausted()
		body, err = c.request(ctx, endpoint, q)
	}
	return body, err
}

func (c *Client) request(ctx context.Context, endpoint string, q url.Values) ([]byte, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/"+endpoint+"?"+q.Encode(), nil)
	if err != nil {
		return nil, errors.New(c.redact(err.Error()))
	}
	// The header keeps the key out of URLs, and so out of logged errors.
	req.Header.Set("Authorization", "apikey "+c.key)
	sent := c.now()
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var uerr *url.Error
		if errors.As(err, &uerr) {
			err = uerr.Err
		}
		return nil, fmt.Errorf("twelvedata: %s: %s", endpoint, c.redact(err.Error()))
	}
	defer func() { _ = resp.Body.Close() }()
	if o, ok := c.limiter.(Observer); ok {
		cost, cerr := strconv.Atoi(resp.Header.Get("Api-Credits-Request"))
		left, lerr := strconv.Atoi(resp.Header.Get("Api-Credits-Left"))
		if cerr != nil {
			cost = 1
		}
		if lerr != nil {
			left = -1
		}
		o.Observe(sent, cost, left)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, fmt.Errorf("twelvedata: %s: read body: %s", endpoint, c.redact(err.Error()))
	}
	var env struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	}
	jsonErr := json.Unmarshal(body, &env)
	switch {
	case resp.StatusCode >= 400:
		msg := env.Message
		if jsonErr != nil || msg == "" {
			msg = http.StatusText(resp.StatusCode)
		}
		return nil, &APIError{Code: resp.StatusCode, Message: c.redact(msg)}
	case jsonErr != nil:
		return nil, fmt.Errorf("twelvedata: %s: invalid JSON answer", endpoint)
	case env.Status == "error" || env.Code >= 400:
		code := env.Code
		if code < 400 {
			code = http.StatusBadGateway
		}
		return nil, &APIError{Code: code, Message: c.redact(env.Message)}
	}
	return body, nil
}

func (c *Client) day() string { return c.now().UTC().Format("2006-01-02") }

func parseNum(raw json.RawMessage) (float64, bool) {
	s := strings.Trim(string(raw), `"`)
	if s == "" || s == "null" {
		return 0, false
	}
	f, err := strconv.ParseFloat(s, 64)
	return f, err == nil
}
