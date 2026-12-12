package main

import (
	"bufio"
	"bytes"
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
	"syscall"
	"time"
)

type api struct {
	ctx    context.Context
	base   string
	client *http.Client
}

func newAPI(ctx context.Context, base string) api {
	return api{ctx, base, &http.Client{
		Transport:     &http.Transport{MaxConnsPerHost: 1},
		Timeout:       130 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (server api) request(path string, body []byte, want int, result any) error {
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
	}
	request, err := http.NewRequestWithContext(server.ctx, method, server.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := server.client.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != want {
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		return fmt.Errorf("%s %s: expected %d, got %s: %s", method, path, want, response.Status, detail)
	}
	decoder := json.NewDecoder(response.Body)
	if err := decoder.Decode(result); err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fmt.Errorf("%s %s: expected end of response, got %v", method, path, err)
	}
	return nil
}

type instance struct{ binary, directory string }

func (host instance) run(ctx context.Context, crash bool, exercise func(api) error) error {
	command := exec.CommandContext(ctx, host.binary)
	command.Dir = host.directory
	command.Env = []string{"HOST=127.0.0.1", "PORT=0", "DB_PATH=" + filepath.Join(host.directory, "eval.sqlite")}
	logs, err := command.StderrPipe()
	if err != nil {
		return err
	}
	if err := command.Start(); err != nil {
		return err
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
		done <- scanner.Err()
	}()
	address, parseErr := netip.ParseAddrPort(<-ready)
	if parseErr != nil || address.Addr() != netip.MustParseAddr("127.0.0.1") || address.Port() == 0 {
		err = errors.New("server did not announce a loopback listener")
	} else {
		server := newAPI(ctx, "http://"+address.String())
		err = exercise(server)
		server.client.CloseIdleConnections()
	}
	kill := crash && err == nil
	if kill {
		err = command.Process.Kill()
	} else {
		_ = command.Process.Signal(os.Interrupt)
	}
	logErr := <-done
	waitErr := command.Wait()
	if kill && command.ProcessState.Sys().(syscall.WaitStatus).Signal() == syscall.SIGKILL {
		waitErr = nil
	} else if kill && waitErr == nil {
		waitErr = errors.New("server exited without SIGKILL")
	}
	return errors.Join(err, logErr, waitErr, ctx.Err())
}
