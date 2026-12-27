package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"unicode/utf8"

	"github.com/rnva822-alt/shiftqueue/internal/queue"
)

const (
	maxBody    = 64 << 10
	maxPayload = 32 << 10
)

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if media := r.Header.Get("Content-Type"); media != "" {
		kind, _, err := mime.ParseMediaType(media)
		if err != nil || kind != "application/json" {
			problem(w, http.StatusUnsupportedMediaType, "expected application/json")
			return nil, false
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			problem(w, http.StatusRequestEntityTooLarge, "request exceeds 64 KiB")
		} else {
			problem(w, http.StatusBadRequest, "could not read request")
		}
		return nil, false
	}
	if !utf8.Valid(body) {
		problem(w, http.StatusBadRequest, "expected UTF-8")
		return nil, false
	}
	return bytes.TrimSpace(body), true
}

func readInput(w http.ResponseWriter, r *http.Request) (queue.Input, bool) {
	body, ok := readBody(w, r)
	if !ok {
		return queue.Input{}, false
	}

	// An omitted attempt budget means three. Explicit zero and null are invalid.
	budget := 3
	var form struct {
		Tenant      string          `json:"tenant"`
		Key         string          `json:"key"`
		Payload     json.RawMessage `json:"payload"`
		MaxAttempts *int            `json:"max_attempts"`
	}
	form.MaxAttempts = &budget
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	switch {
	case decoder.Decode(&form) != nil || decoder.Decode(new(any)) != io.EOF:
		problem(w, http.StatusBadRequest, "expected one job object with known fields")
	case !validToken(form.Tenant, 64):
		problem(w, http.StatusBadRequest, "invalid tenant")
	case !validToken(form.Key, 128):
		problem(w, http.StatusBadRequest, "invalid key")
	case len(form.Payload) == 0 || form.Payload[0] != '{':
		problem(w, http.StatusBadRequest, "payload must be a JSON object")
	case len(form.Payload) > maxPayload:
		problem(w, http.StatusRequestEntityTooLarge, "payload exceeds 32 KiB")
	case form.MaxAttempts == nil || *form.MaxAttempts < 1 || *form.MaxAttempts > 10:
		problem(w, http.StatusBadRequest, "max_attempts must be between 1 and 10")
	default:
		return queue.Input{Tenant: form.Tenant, Key: form.Key, Payload: form.Payload, MaxAttempts: *form.MaxAttempts}, true
	}
	return queue.Input{}, false
}

func validToken(s string, limit int) bool {
	if len(s) == 0 || len(s) > limit {
		return false
	}
	for _, ch := range s {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' || ch == '-') {
			return false
		}
	}
	return true
}
