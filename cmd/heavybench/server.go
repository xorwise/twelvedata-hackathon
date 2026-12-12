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
	"runtime"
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

func (server api) ticks(body []byte, count int) error {
	var result struct{ Accepted int }
	if err := server.request("/eval/ticks", body, 200, &result); err != nil {
		return err
	}
	if result.Accepted != count {
		return fmt.Errorf("accepted %d of %d ticks", result.Accepted, count)
	}
	return nil
}

type status struct {
	Mode                               string
	Rules, Groups, Indicators, Symbols int
	Ticks, Alerts, Commits             int
	CommitNS                           int64 `json:"commit_ns"`
}

func (server api) check(load workload, ticks, alerts, minCommits, maxCommits int) (status, error) {
	var got status
	if err := server.request("/status", nil, 200, &got); err != nil {
		return got, err
	}
	if got.Mode != "offline" || got.Rules != load.rules+load.sidecars || got.Groups != load.plans+load.sidecars ||
		got.Symbols != min(1, load.rules)+load.sidecars || got.Indicators != min(1, load.rules)*18 ||
		got.Ticks != ticks || got.Alerts != alerts || got.Commits < minCommits || got.Commits > maxCommits {
		return got, fmt.Errorf("unexpected status %+v: want offline workload=%+v ticks=%d alerts=%d commits=%d..%d", got, load, ticks, alerts, minCommits, maxCommits)
	}
	return got, nil
}

type instance struct{ binary, db string }

func (host instance) storage(phase string) error {
	var sizes [3]int64
	for index, suffix := range []string{"", "-wal", "-shm"} {
		info, err := os.Stat(host.db + suffix)
		if err == nil {
			sizes[index] = info.Size()
		} else if index == 0 || !os.IsNotExist(err) {
			return err
		}
	}
	fmt.Printf("storage=%s db_bytes=%d wal_bytes=%d shm_bytes=%d total_bytes=%d\n", phase, sizes[0], sizes[1], sizes[2], sizes[0]+sizes[1]+sizes[2])
	return nil
}

func (host instance) run(ctx context.Context, initial workload, exercise func(api) error) error {
	command := exec.CommandContext(ctx, host.binary)
	command.Dir = filepath.Dir(host.db)
	command.Env = []string{"HOST=127.0.0.1", "PORT=0", "DB_PATH=" + host.db}
	logs, err := command.StderrPipe()
	if err != nil {
		return err
	}
	start := time.Now()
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
		if _, err = server.check(initial, 0, 0, 0, 0); err == nil {
			fmt.Printf("start_to_status=%s restored_rules=%d\n", time.Since(start), initial.rules+initial.sidecars)
			err = exercise(server)
		}
		server.client.CloseIdleConnections()
	}
	crash := initial.rules == 0 && err == nil
	if crash {
		err = command.Process.Kill()
	} else {
		_ = command.Process.Signal(os.Interrupt)
	}
	logErr := <-done
	waitErr := command.Wait()
	state := command.ProcessState
	if crash && state.Sys().(syscall.WaitStatus).Signal() == syscall.SIGKILL {
		waitErr = nil
		fmt.Println("signal=SIGKILL")
	} else if crash && waitErr == nil {
		waitErr = errors.New("server exited without SIGKILL")
	}
	fmt.Printf("server_cpu=%s", state.UserTime()+state.SystemTime())
	if runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
		peak := state.SysUsage().(*syscall.Rusage).Maxrss
		if runtime.GOOS == "linux" {
			peak *= 1024
		}
		fmt.Printf(" peak_rss_bytes=%d", peak)
	}
	fmt.Println()
	return errors.Join(err, logErr, waitErr, ctx.Err())
}
