package main

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"time"
)

var engines = []string{"sqlite", "bbolt", "pebble"}

type workload struct {
	Input    input
	Expected fingerprint
}

type diskSize struct {
	Logical   int64 `json:"logical_bytes"`
	Allocated int64 `json:"allocated_bytes"`
}

type report struct {
	Engine   string `json:"engine"`
	Platform string `json:"platform"`
	Rules    int    `json:"rules"`
	Users    int    `json:"users"`
	measurements
	Disk     diskSize    `json:"disk_after_kill"`
	Restart  float64     `json:"restart_to_checkpoint_ms"`
	Reopen   float64     `json:"reopen_and_checkpoint_ms"`
	Verify   float64     `json:"recovery_verify_ms"`
	Verified fingerprint `json:"verified_before_and_after_kill"`
}

func main() {
	if len(os.Args) == 3 && (os.Args[1] == "worker" || os.Args[1] == "recover") {
		child := worker
		if os.Args[1] == "recover" {
			child = recoverStore
		}
		if err := child(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, "storage worker:", err)
			os.Exit(1)
		}
		return
	}
	kind := flag.String("engine", "all", "all, sqlite, bbolt or pebble")
	small := flag.Int("small", 100, "transactions per small phase (1-10000)")
	spikes := flag.Int("spikes", 10, "100k-receipt transactions (1-100)")
	dir := flag.String("dir", "", "parent for temporary files (default: system temp)")
	timeout := flag.Duration("timeout", 10*time.Minute, "overall worker deadline")
	flag.Parse()
	if flag.NArg() != 0 || (*kind != "all" && !slices.Contains(engines, *kind)) || *small < 1 || *small > 10_000 || *spikes < 1 || *spikes > 100 || *timeout <= 0 {
		flag.Usage()
		os.Exit(2)
	}
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(root, *timeout)
	err := run(ctx, *dir, *kind, *small, *spikes)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "storage:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, parent, kind string, small, spikes int) (err error) {
	root, err := os.MkdirTemp(parent, "storagebench-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(root)) }()
	data, err := prepare(filepath.Join(root, "source.sqlite"), rules, users, small, spikes)
	if err != nil {
		return fmt.Errorf("prepare input: %w", err)
	}
	expected, err := data.expected()
	if err != nil {
		return err
	}
	for _, name := range engines {
		if kind != "all" && name != kind {
			continue
		}
		result, err := exercise(ctx, root, name, workload{data, expected})
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
			return err
		}
	}
	return nil
}

func worker(kind string) error {
	var load workload
	if err := gob.NewDecoder(os.Stdin).Decode(&load); err != nil {
		return err
	}
	db, err := openStore(kind, ".", true)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	result, err := measure(db, load.Input, load.Expected)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return err
	}
	_, err = io.Copy(io.Discard, os.Stdin)
	return err
}

func writeAndKill(ctx context.Context, dir, kind string, load workload) (measurements, error) {
	var result measurements
	binary, err := os.Executable()
	if err != nil {
		return result, err
	}
	command := exec.CommandContext(ctx, binary, "worker", kind)
	command.Dir = dir
	command.Stderr = os.Stderr
	request, err := command.StdinPipe()
	if err != nil {
		return result, err
	}
	defer func() { _ = request.Close() }()
	response, err := command.StdoutPipe()
	if err != nil {
		return result, err
	}
	if err := command.Start(); err != nil {
		return result, err
	}
	err = gob.NewEncoder(request).Encode(load)
	if err == nil {
		err = json.NewDecoder(response).Decode(&result)
	}
	killErr := command.Process.Kill()
	waitErr := command.Wait()
	if command.ProcessState != nil && command.ProcessState.Sys().(syscall.WaitStatus).Signal() == syscall.SIGKILL {
		waitErr = nil
	} else {
		waitErr = errors.Join(errors.New("writer did not die by SIGKILL"), waitErr)
	}
	return result, errors.Join(err, killErr, waitErr, ctx.Err())
}

func exercise(ctx context.Context, root, kind string, load workload) (result report, err error) {
	dir, err := os.MkdirTemp(root, kind+"-")
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	result.Engine, result.Platform = kind, runtime.GOOS+"/"+runtime.GOARCH
	result.Users = len(load.Input.Owners)
	result.Rules = load.Input.Rules
	result.measurements, err = writeAndKill(ctx, dir, kind, load)
	if err != nil {
		return result, fmt.Errorf("write/kill: %w", err)
	}
	err = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			result.Disk.Logical += info.Size()
			result.Disk.Allocated += info.Sys().(*syscall.Stat_t).Blocks * 512
		}
		return err
	})
	if err != nil {
		return result, err
	}
	if err := result.restart(ctx, dir, load.Expected); err != nil {
		return result, fmt.Errorf("after SIGKILL: %w", err)
	}
	result.Verified = load.Expected
	return result, ctx.Err()
}

func (result *report) restart(ctx context.Context, dir string, expected fingerprint) error {
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	request, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	command := exec.CommandContext(ctx, binary, "recover", result.Engine)
	command.Dir, command.Stdin, command.Stderr = dir, bytes.NewReader(request), os.Stderr
	response, err := command.StdoutPipe()
	if err != nil {
		return err
	}
	start := time.Now()
	if err := command.Start(); err != nil {
		return err
	}
	decoder := json.NewDecoder(response)
	err = decoder.Decode(&result.Reopen)
	result.Restart = millis(time.Since(start))
	if err == nil {
		err = decoder.Decode(&result.Verify)
	}
	return errors.Join(err, command.Wait(), ctx.Err())
}

func recoverStore(kind string) (err error) {
	var expected fingerprint
	if err := json.NewDecoder(os.Stdin).Decode(&expected); err != nil {
		return err
	}
	start := time.Now()
	db, err := openStore(kind, ".", false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	body, err := db.checkpoint()
	if err != nil {
		return err
	}
	if newDigest(body).result.Checkpoint != expected.Checkpoint {
		return errors.New("recovered checkpoint does not match")
	}
	encoder := json.NewEncoder(os.Stdout)
	if err := encoder.Encode(millis(time.Since(start))); err != nil {
		return err
	}
	start = time.Now()
	if err := verify(db, body, expected); err != nil {
		return err
	}
	return encoder.Encode(millis(time.Since(start)))
}
