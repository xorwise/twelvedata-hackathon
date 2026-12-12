package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type api struct {
	base   string
	client *http.Client
	pid    int
}

func (server api) request(ctx context.Context, path, body string, result any) error {
	reader, err := server.open(ctx, path, body)
	if err != nil {
		return err
	}
	defer func() { _ = reader.Close() }()
	return json.NewDecoder(reader).Decode(result)
}

func (server api) open(ctx context.Context, path, body string) (io.ReadCloser, error) {
	method, want := http.MethodGet, http.StatusOK
	if body != "" {
		method = http.MethodPost
		if path != "/eval/ticks" {
			want = http.StatusCreated
		}
	}
	request, err := http.NewRequestWithContext(ctx, method, server.base+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := server.client.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != want {
		defer func() { _ = response.Body.Close() }()
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		return nil, fmt.Errorf("%s %s: %s: %s", method, path, response.Status, detail)
	}
	return response.Body, nil
}

type instance struct {
	binary, directory string
}

type processUsage struct {
	cpu     time.Duration
	peakKiB int64
}

func (host instance) run(ctx context.Context, feedURL string, exercise func(api) error) (processUsage, error) {
	command := exec.CommandContext(ctx, host.binary)
	command.Dir = host.directory
	command.Env = []string{"HOST=127.0.0.1", "PORT=0", "DB_PATH=" + filepath.Join(host.directory, "bench.sqlite"), "TD_WS_URL=" + feedURL}
	logs, err := command.StderrPipe()
	if err != nil {
		return processUsage{}, err
	}
	if err := command.Start(); err != nil {
		return processUsage{}, err
	}
	ready := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(logs)
		for scanner.Scan() {
			var entry struct{ Msg, Level, Address, Error string }
			if json.Unmarshal(scanner.Bytes(), &entry) == nil {
				switch {
				case entry.Msg == "listening":
					ready <- entry.Address
				case entry.Level == "ERROR":
					fmt.Fprintln(os.Stderr, entry.Msg, entry.Error)
				}
			}
		}
		close(ready)
		done <- errors.Join(scanner.Err(), command.Wait())
	}()
	address, parseErr := netip.ParseAddrPort(<-ready)
	if parseErr != nil || address.Addr() != netip.MustParseAddr("127.0.0.1") || address.Port() == 0 {
		err = errors.New("server did not announce a loopback listener")
	} else {
		client := &http.Client{
			Transport:     &http.Transport{MaxIdleConnsPerHost: 24},
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		err = exercise(api{base: "http://" + address.String(), client: client, pid: command.Process.Pid})
		client.CloseIdleConnections()
	}
	_ = command.Process.Signal(os.Interrupt)
	err = errors.Join(err, <-done, ctx.Err())
	state := command.ProcessState
	return processUsage{state.UserTime() + state.SystemTime(), peakRSS(state)}, err
}

type source struct {
	mu   sync.Mutex
	conn *websocket.Conn
}

func (feed *source) write(frame []byte) (time.Time, error) {
	feed.mu.Lock()
	defer feed.mu.Unlock()
	if feed.conn == nil {
		return time.Time{}, errors.New("no WebSocket client")
	}
	if err := feed.conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return time.Time{}, err
	}
	sent := time.Now()
	return sent, feed.conn.WriteMessage(websocket.TextMessage, frame)
}

func (feed *source) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	upgrader := websocket.Upgrader{HandshakeTimeout: 5 * time.Second}
	conn, err := upgrader.Upgrade(writer, request, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	feed.mu.Lock()
	if feed.conn != nil {
		feed.mu.Unlock()
		return
	}
	feed.conn = conn
	feed.mu.Unlock()
	conn.SetReadLimit(64 << 10)
	for {
		var message struct {
			Action string
			Params struct{ Symbols string }
		}
		if conn.ReadJSON(&message) != nil {
			return
		}
		reply := map[string]any{"status": "ok", "event": "heartbeat"}
		switch message.Action {
		case "subscribe", "unsubscribe":
			reply["event"] = message.Action + "-status"
			reply["success"] = strings.Split(message.Params.Symbols, ",")
		case "heartbeat":
		default:
			return
		}
		data, _ := json.Marshal(reply)
		if _, err := feed.write(data); err != nil {
			return
		}
	}
}
