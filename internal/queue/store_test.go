package queue

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestInputBoundaries(t *testing.T) {
	const limit = 32 * 1024
	valid := Input{
		Tenant: strings.Repeat("_", 64), Key: strings.Repeat("-", 128),
		Payload:     json.RawMessage(`{"x":"` + strings.Repeat("a", limit-8) + `"}`),
		MaxAttempts: 10,
	}
	if err := valid.validate(); err != nil {
		t.Fatal(err)
	}
	for _, modify := range []func(*Input){
		func(i *Input) { i.Tenant += "x" },
		func(i *Input) { i.Key += "x" },
		func(i *Input) { i.Tenant = "" },
		func(i *Input) { i.Key = "" },
		func(i *Input) { i.Tenant = "acme/1" },
		func(i *Input) { i.Key = "A B" },
		func(i *Input) { i.MaxAttempts = -1 },
		func(i *Input) { i.MaxAttempts = 11 },
		func(i *Input) { i.Payload = append(i.Payload, ' ') },
		func(i *Input) { i.Payload = nil },
		func(i *Input) { i.Payload = json.RawMessage("[]") },
		func(i *Input) { i.Payload = json.RawMessage("null") },
		func(i *Input) { i.Payload = json.RawMessage("{}{}") },
		func(i *Input) { i.Payload = json.RawMessage("{") },
		func(i *Input) { i.Payload = json.RawMessage("{\"x\":\"\xff\"}") },
	} {
		in := valid
		modify(&in)
		if !errors.Is(in.validate(), ErrInvalid) {
			t.Errorf("accepted invalid input: tenant=%q key=%q payload size=%d max=%d",
				in.Tenant, in.Key, len(in.Payload), in.MaxAttempts)
		}
	}
}

func TestInvalidCallsDoNotReachDatabase(t *testing.T) {
	ctx := context.Background()
	s := New(nil)
	const id = "00000000-0000-0000-0000-000000000000"
	for _, worker := range []string{"", "a/b", "a b", strings.Repeat("x", 65)} {
		_, err := s.Claim(ctx, worker, time.Minute)
		requireError(t, err, ErrInvalid)
		requireError(t, s.Complete(ctx, id, worker, 1, nil), ErrInvalid)
	}
	for _, lease := range []time.Duration{-1, 0, time.Nanosecond} {
		_, err := s.Claim(ctx, "ok", lease)
		requireError(t, err, ErrInvalid)
		requireError(t, s.Heartbeat(ctx, id, "ok", 1, lease), ErrInvalid)
	}
	_, err := s.Get(ctx, "abc")
	requireError(t, err, ErrInvalid)
	_, err = s.List(ctx, "", 201)
	requireError(t, err, ErrInvalid)
	_, err = s.List(ctx, "!", 20)
	requireError(t, err, ErrInvalid)
	_, err = s.List(ctx, "", 0)
	requireError(t, err, ErrInvalid)
	requireError(t, s.Complete(ctx, id, "w", 1, json.RawMessage("{")), ErrInvalid)
	requireError(t, s.Fail(ctx, id, "w", 1, "bad\x00text"), ErrInvalid)
}

func requireError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
