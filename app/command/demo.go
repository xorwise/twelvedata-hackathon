package command

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"
	"github.com/xorwise/twelvedata-hackathon/app/market/simulator"
)

func demo(command *cobra.Command, _ []string) error {
	directory, err := os.MkdirTemp("", "latch-demo-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(directory) }()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(command.Context())
	defer cancel(nil)
	exchange := http.Server{Handler: simulator.New(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	defer func() { _ = exchange.Close() }()
	go func() {
		if err := exchange.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			cancel(err)
		}
	}()
	address := listener.Addr().String()
	slog.Info("Demo: synthetic prices, temporary database. Try a price alert above 100. Ctrl+C discards this session.")
	err = run(ctx, settings{demo: true, path: filepath.Join(directory, "demo.sqlite"), rest: "http://" + address, socket: "ws://" + address + "/feed"})
	if err != nil || command.Context().Err() != nil {
		return err
	}
	return context.Cause(ctx)
}
