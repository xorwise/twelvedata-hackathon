package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	maxQueryBytes = 8192
	maxBodyBytes  = 4 << 20
)

var (
	namePattern    = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`)
	errInvalid     = errors.New("invalid market request")
	errUnavailable = errors.New("market data service unavailable")
	errRejected    = errors.New("market data request rejected")
)

func validateBase(baseURL, apiKey string) (string, error) {
	base, err := url.Parse(baseURL)
	if err != nil || base.Hostname() == "" || base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return "", errInvalid
	}
	local := net.ParseIP(base.Hostname()).IsLoopback() || strings.EqualFold(base.Hostname(), "localhost")
	localHTTP := local && base.Scheme == "http"
	if base.Scheme != "https" && !localHTTP || apiKey == "" && !local {
		return "", errInvalid
	}
	for _, char := range apiKey {
		if char < '!' || char > '~' {
			return "", errInvalid
		}
	}
	return strings.TrimRight(base.String(), "/"), nil
}

func (client *Client) target(endpoint string, params url.Values) (string, error) {
	if !namePattern.MatchString(endpoint) || len(params) > 64 {
		return "", errInvalid
	}
	query := make(url.Values, len(params))
	size := 0
	for name, values := range params {
		if !namePattern.MatchString(name) {
			return "", errInvalid
		}
		name = strings.ToLower(name)
		switch name {
		case "apikey", "api_key", "api-key", "authorization", "callback":
			return "", errInvalid
		}
		for _, value := range values {
			size += len(name) + len(value) + 2
			if size > maxQueryBytes {
				return "", errInvalid
			}
			if strings.HasPrefix(name, "symbol") {
				value = strings.ToUpper(strings.TrimSpace(value))
				if strings.Contains(value, "EVAL:") {
					return "", ErrNotFound
				}
			}
			query.Add(name, value)
		}
	}
	for _, values := range query {
		slices.Sort(values)
	}
	target := client.base + "/" + strings.ToLower(endpoint)
	if encoded := query.Encode(); encoded != "" {
		if len(encoded) > maxQueryBytes {
			return "", errInvalid
		}
		target += "?" + encoded
	}
	return target, nil
}

func newHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			MaxConnsPerHost:        maxConcurrent,
			MaxIdleConnsPerHost:    maxConcurrent,
			IdleConnTimeout:        60 * time.Second,
			TLSHandshakeTimeout:    5 * time.Second,
			MaxResponseHeaderBytes: 64 << 10,
			ForceAttemptHTTP2:      true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (client *Client) fetch(ctx context.Context, target string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, errInvalid
	}
	if client.apiKey != "" {
		req.Header.Set("Authorization", "apikey "+client.apiKey)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.http.Do(req)
	if err != nil {
		return nil, errUnavailable
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusTooManyRequests:
		return nil, errLimited
	case http.StatusNotFound, http.StatusNoContent:
		return nil, ErrNotFound
	}
	if resp.StatusCode/100 == 3 {
		return nil, errUnavailable
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil || len(body) > maxBodyBytes {
		return nil, errUnavailable
	}
	if err := responseError(resp.StatusCode, bytes.TrimSpace(body)); err != nil {
		return nil, err
	}
	return body, nil
}

func responseError(status int, body []byte) error {
	var envelope struct {
		Status  string          `json:"status"`
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
	}
	if len(body) > 0 && body[0] == '[' && status/100 == 2 && json.Valid(body) {
		return nil
	}
	if len(body) == 0 || body[0] != '{' || json.Unmarshal(body, &envelope) != nil {
		return errUnavailable
	}
	code, _ := strconv.Atoi(strings.Trim(string(envelope.Code), `"`))
	switch {
	case code == http.StatusTooManyRequests:
		return errLimited
	case status >= 500 || code >= 500:
		return errUnavailable
	case status == 401 || status == 403 || code == 401 || code == 403:
		return errRejected
	case code == http.StatusNotFound || code == http.StatusNoContent:
		return ErrNotFound
	case status >= 400 || code >= 400 || strings.EqualFold(envelope.Status, "error"):
		if missingData(strings.ToLower(envelope.Message)) {
			return ErrNotFound
		}
		return errRejected
	default:
		return nil
	}
}

func missingData(message string) bool {
	for _, phrase := range []string{"api key", "subscription", "plan", "temporarily"} {
		if strings.Contains(message, phrase) {
			return false
		}
	}
	for _, phrase := range []string{
		"no data", "data not found", "not applicable", "not available for", "not supported for",
		"invalid symbol", "unknown symbol", "only available for stocks", "available only for stocks",
	} {
		if strings.Contains(message, phrase) {
			return true
		}
	}
	return strings.Contains(message, "symbol") && (strings.Contains(message, "is missing") ||
		strings.Contains(message, "not found") || strings.Contains(message, "does not exist"))
}
