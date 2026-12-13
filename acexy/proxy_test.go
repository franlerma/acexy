package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"javinator9889/acexy/lib/acexy"
)

// newTestProxy runs the proxy against a fake engine. IDs starting with "a" play forever, with
// "b" end after some data, and any other ID never sends any.
func newTestProxy(t *testing.T) *httptest.Server {
	t.Helper()
	chunk := make([]byte, 188*1000)
	var engine *httptest.Server
	engine = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, playing := strings.CutPrefix(r.URL.Path, "/play/")
		if !playing {
			fmt.Fprintf(w, `{"response":{"playback_url":"%s/play/%s","command_url":"%s/cmd"}}`,
				engine.URL, r.URL.Query().Get("id"), engine.URL)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		for i := 0; id[0] == 'a' || (id[0] == 'b' && i < 10); i++ {
			if _, err := w.Write(chunk); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			time.Sleep(time.Millisecond)
		}
		if id[0] != 'b' {
			<-r.Context().Done()
		}
	}))
	u, _ := url.Parse(engine.URL)
	port, _ := strconv.Atoi(u.Port())
	a := &acexy.Acexy{
		Scheme: "http", Host: u.Hostname(), Port: port, Endpoint: acexy.MPEG_TS_ENDPOINT,
		EmptyTimeout: 300 * time.Millisecond, EmptyRetryCount: 1,
		BufferSize: 1 << 20, ClientBufferSize: 4 << 20, NoResponseTimeout: time.Second,
	}
	a.Init()
	server := httptest.NewServer(&Proxy{Acexy: a})
	t.Cleanup(func() {
		server.CloseClientConnections()
		engine.CloseClientConnections()
		server.Close()
		engine.Close()
	})
	return server
}

func TestStreamHeaders(t *testing.T) {
	server := newTestProxy(t)
	resp, err := http.Get(server.URL + "/ace/getstream?id=a" + strings.Repeat("0", 39))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := resp.Header.Get("Content-Type"); resp.StatusCode != http.StatusOK || got != "video/MP2T" {
		t.Fatalf("got status %d, content type %q", resp.StatusCode, got)
	}
	if _, err := io.ReadFull(resp.Body, make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
}

// Meant for -race: clients join and leave live, ending and dead streams, some without reading.
func TestClientsComeAndGo(t *testing.T) {
	server := newTestProxy(t)
	var wg sync.WaitGroup
	for i := range 60 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(50+i*20)*time.Millisecond)
			defer cancel()
			id := fmt.Sprintf("%c%039x", "abc"[i%3], i%12)
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/ace/getstream?id="+id, nil)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				return
			}
			defer resp.Body.Close()
			if i%5 == 0 {
				<-ctx.Done()
				return
			}
			io.Copy(io.Discard, resp.Body)
		}()
	}
	wg.Wait()

	client := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for {
		resp, err := client.Get(server.URL + "/ace/status")
		if err != nil {
			t.Fatalf("proxy not responding: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if strings.TrimSpace(string(body)) == `{"streams":0}` {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("streams not released: %s", body)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// The handler must not return while the stream is writing, nor wait forever for a stuck client.
func TestFinishAbortsBlockedWrite(t *testing.T) {
	result := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out := &clientWriter{w: w}
		blocked := make(chan struct{})
		go func() {
			close(blocked)
			_, err := out.Write(make([]byte, 64<<20))
			result <- err
		}()
		<-blocked
		time.Sleep(100 * time.Millisecond)
		out.finish()
		select {
		case err := <-result:
			result <- err
		case <-time.After(time.Second):
			result <- errors.New("write still running after finish")
		}
		if _, err := out.Write([]byte("late")); !errors.Is(err, io.ErrClosedPipe) {
			t.Errorf("write after finish: got %v", err)
		}
	}))
	defer server.Close()
	resp, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close() // never read
	select {
	case err := <-result:
		if err == nil || strings.Contains(err.Error(), "still running") {
			t.Fatalf("blocked write not aborted: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("finish never returned")
	}
}
