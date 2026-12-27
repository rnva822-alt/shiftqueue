package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConfigurationErrorsHideCredentials(t *testing.T) {
	for _, dsn := range []string{"", "postgres://user:PRIVATE@%not-a-host/queue"} {
		t.Setenv("DATABASE_URL", dsn)
		err := run(t.Context())
		if err == nil || strings.Contains(err.Error(), "PRIVATE") {
			t.Fatal("expected a safe configuration error")
		}
	}
}

type observedListener struct {
	net.Listener
	closed chan struct{}
	once   sync.Once
}

func (l *observedListener) Close() error {
	err := l.Listener.Close()
	l.once.Do(func() { close(l.closed) })
	return err
}

func TestShutdownDrainsActiveRequest(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &observedListener{Listener: listener, closed: make(chan struct{})}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	started, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
			t.Error("in-flight request was canceled")
		case <-release:
			_, _ = io.WriteString(w, "done")
		}
	})
	done := make(chan error, 1)
	go func() { done <- serve(ctx, l, handler) }()
	client := &http.Client{Timeout: 5 * time.Second}
	response := make(chan string, 1)
	go func() {
		res, err := client.Get("http://" + l.Addr().String())
		if err != nil {
			response <- err.Error()
			return
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		response <- string(body)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	stop()
	select {
	case <-l.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("still accepting requests")
	}
	finish()
	if body := <-response; body != "done" {
		t.Fatalf("unexpected response: %q", body)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not finish")
	}
}
