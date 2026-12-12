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
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"
)

type phase struct {
	start   time.Time
	samples []time.Duration
}

func (stats phase) report(name string, ticks, alerts int) {
	elapsed := time.Since(stats.start)
	slices.Sort(stats.samples)
	count := len(stats.samples)
	percentile := func(rank int) int64 { return stats.samples[(count*rank-1)/100].Microseconds() }
	rate := func(units int) float64 { return float64(units) / elapsed.Seconds() }
	fmt.Printf("phase=%s elapsed=%s requests=%d requests/s=%.1f request_us p50=%d p95=%d p99=%d max=%d",
		name, elapsed, count, rate(count), percentile(50), percentile(95), percentile(99), percentile(100))
	if ticks > 0 {
		fmt.Printf(" ticks=%d ticks/s=%.1f", ticks, rate(ticks))
	}
	if alerts > 0 {
		fmt.Printf(" alerts=%d alerts/s=%.1f", alerts, rate(alerts))
	}
	fmt.Println()
}

func fanoutReport(samples []time.Duration, rules int) string {
	var report strings.Builder
	fmt.Fprintf(&report, "phase=fanout_first requests=1 ticks=1 alerts=%d request_us=%d\n", rules, samples[0].Microseconds())
	repeats := make([]int64, len(samples)-1)
	for index, duration := range samples[1:] {
		repeats[index] = duration.Microseconds()
	}
	count := len(repeats)
	fmt.Fprintf(&report, "phase=fanout_repeat requests=%d ticks=%d alerts=%d request_us samples=%v", count, count, count*rules, repeats)
	if count > 1 {
		slices.Sort(repeats)
		fmt.Fprintf(&report, " min=%d p50=%d max=%d", repeats[0], repeats[(count-1)/2], repeats[count-1])
	}
	report.WriteByte('\n')
	return report.String()
}

type api struct {
	ctx    context.Context
	base   string
	client *http.Client
}

func (server api) request(path, body string, want int, result any, stats *phase) error {
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	request, err := http.NewRequestWithContext(server.ctx, method, server.base+path, strings.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	start := time.Now()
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
	if stats != nil {
		stats.samples = append(stats.samples, time.Since(start))
	}
	return nil
}

type status struct {
	Mode                                           string
	Rules, Groups, Symbols, Ticks, Alerts, Commits int
}

func (server api) check(rules, ticks, alerts, commits int) error {
	var got status
	if err := server.request("/status", "", 200, &got, nil); err != nil {
		return err
	}
	want := status{"offline", rules, rules, min(1, rules), ticks, alerts, commits}
	if got != want {
		return fmt.Errorf("status: got %+v, want %+v", got, want)
	}
	return nil
}

type instance struct{ binary, db string }

func (host instance) storage(name string) error {
	var total int64
	fmt.Printf("storage=%s", name)
	for _, suffix := range []string{"", "-wal", "-shm"} {
		var size int64
		info, err := os.Stat(host.db + suffix)
		if err == nil {
			size = info.Size()
		} else if suffix == "" || !os.IsNotExist(err) {
			return err
		}
		total += size
		fmt.Printf(" db%s_bytes=%d", suffix, size)
	}
	fmt.Printf(" total_bytes=%d\n", total)
	return nil
}

func (host instance) run(ctx context.Context, restored int, exercise func(api) error) error {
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
		client := &http.Client{Transport: &http.Transport{}, Timeout: 130 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		server := api{ctx, "http://" + address.String(), client}
		if err = server.check(restored, 0, 0, 0); err == nil {
			fmt.Printf("start_to_status=%s restored_rules=%d\n", time.Since(start), restored)
			err = exercise(server)
		}
		client.CloseIdleConnections()
	}
	crash := restored == 0 && err == nil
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
	}
	fmt.Printf("process restored_rules=%d cpu=%s", restored, state.UserTime()+state.SystemTime())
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
