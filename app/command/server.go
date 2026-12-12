package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/spf13/cobra"
	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/engine/controller"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
	"github.com/xorwise/twelvedata-hackathon/app/market"
	"github.com/xorwise/twelvedata-hackathon/app/market/gateway"
	"github.com/xorwise/twelvedata-hackathon/app/market/stream"
	"github.com/xorwise/twelvedata-hackathon/app/market/worker"
)

func Execute() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	root := &cobra.Command{Use: "latch", Short: "Run the Latch market alert engine", Args: cobra.NoArgs, SilenceUsage: true, SilenceErrors: true, RunE: serve}
	root.Example = "  latch demo    # Disposable local market, no credentials\n  latch serve   # Persistent engine; set TWELVE_DATA_API_KEY_FILE for live data"
	root.AddCommand(&cobra.Command{Use: "demo", Short: "Try alerts with a local synthetic exchange and a temporary database", Args: cobra.NoArgs, RunE: demo})
	root.AddCommand(&cobra.Command{Use: "serve", Short: "Start the HTTP server and market workers", Args: cobra.NoArgs, RunE: serve})
	if err := root.Execute(); err != nil {
		slog.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func secret(key string) (string, error) {
	if path := os.Getenv(key + "_FILE"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("cannot read %s_FILE", key)
		}
		value := strings.TrimSpace(string(data))
		if value == "" {
			return "", fmt.Errorf("%s_FILE is empty", key)
		}
		return value, nil
	}
	return strings.TrimSpace(os.Getenv(key)), nil
}

type settings struct {
	path, key, rest, socket string
	demo                    bool
}

func serve(command *cobra.Command, _ []string) error {
	key, err := secret("TWELVE_DATA_API_KEY")
	if err != nil {
		return err
	}
	config := settings{path: env("DB_PATH", "data/latch.sqlite"), key: key, rest: os.Getenv("TD_REST_URL"), socket: os.Getenv("TD_WS_URL")}
	if key != "" {
		if config.rest != "" || config.socket != "" {
			return errors.New("unset TWELVE_DATA_API_KEY and TWELVE_DATA_API_KEY_FILE when using local fixture endpoints")
		}
		config.rest = "https://api.twelvedata.com"
		config.socket = "wss://ws.twelvedata.com/v1/quotes/price"
	}
	return run(command.Context(), config)
}

func run(parent context.Context, config settings) error {
	ctx, stop := signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
	defer stop()
	started := time.Now()
	file, err := repository.Open(config.path, 8)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	core, err := engine.New(file.DB)
	if err != nil {
		return err
	}
	slog.Info("state restored", "rules", core.Stats().Rules, "elapsed", time.Since(started))
	runtime := &worker.Runtime{Core: core, Fixture: config.key == "", Demo: config.demo}
	api := controller.API{Engine: core, Status: runtime.Status}
	if config.rest != "" {
		cache, err := repository.Open(config.path+".market", 1)
		if err != nil {
			return err
		}
		defer func() { _ = cache.Close() }()
		runtime.REST, err = gateway.New(cache.DB, config.rest, config.key, 610)
		if err != nil {
			return err
		}
		api.Backtest = market.History{API: runtime.REST}.Backtest
	}
	if config.key != "" {
		if err := core.LimitStream(500); err != nil {
			return err
		}
	}
	if config.socket != "" {
		runtime.Socket, err = stream.New(config.socket, config.key)
		if err != nil {
			return err
		}
	}
	server := &http.Server{Handler: api.Router(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 130 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 32768}
	listener, err := net.Listen("tcp", net.JoinHostPort(env("HOST", "127.0.0.1"), env("PORT", "8080")))
	if err != nil {
		return err
	}
	runtime.Start(ctx)
	defer func() { stop(); runtime.Wait() }()
	mode := "offline"
	if config.key != "" {
		mode = "live"
	} else if config.socket != "" || config.rest != "" {
		mode = "fixture"
	}
	address := listener.Addr().(*net.TCPAddr)
	local := address.String()
	if address.IP.IsUnspecified() {
		local = fmt.Sprintf("127.0.0.1:%d", address.Port)
	}
	slog.Info("listening", "address", address.String(), "workspace", "http://"+local+"/", "mode", mode)
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	select {
	case <-ctx.Done():
	case err := <-core.Fault():
		_ = server.Close()
		return err
	case err := <-failed:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		_ = server.Close()
		return err
	}
	return nil
}
