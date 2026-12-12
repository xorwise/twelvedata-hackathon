package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/gorilla/websocket"
)

func main() {
	file := flag.String("file", "fixtures/sample.jsonl", "JSON lines, one WebSocket text message per line")
	rate := flag.Int("rate", 10, "messages per second per client, 0 for unpaced")
	repeat := flag.Int("repeat", 0, "passes per client, 0 for continuous replay")
	port := flag.Int("port", 8090, "localhost port")
	flag.Parse()
	if *rate < 0 || *repeat < 0 {
		log.Fatal("rate and repeat must be non-negative")
	}
	frames, err := load(*file)
	if err != nil {
		log.Fatal(err)
	}
	listener, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(*port)))
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	upgrader := websocket.Upgrader{}
	mux.HandleFunc("GET /feed", func(response http.ResponseWriter, request *http.Request) {
		if request.Host != listener.Addr().String() {
			http.Error(response, "use the advertised loopback address", http.StatusForbidden)
			return
		}
		conn, err := upgrader.Upgrade(response, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		conn.SetReadLimit(64 << 10)
		go func() {
			for {
				if _, _, err := conn.NextReader(); err != nil {
					_ = conn.Close()
					return
				}
			}
		}()
		if err := replay(conn, frames, *rate, *repeat); err != nil {
			log.Printf("replay stopped: %v", err)
		}
	})
	log.Printf("ws://%s/feed (%d frames, rate=%d, repeat=%d)", listener.Addr(), len(frames), *rate, *repeat)
	server := http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(server.Serve(listener))
}

func load(path string) ([][]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(nil, 4<<20)
	var frames [][]byte
	for line := 1; scanner.Scan(); line++ {
		data := bytes.TrimSpace(scanner.Bytes())
		if len(data) == 0 {
			continue
		}
		if !json.Valid(data) {
			return nil, fmt.Errorf("invalid JSON at line %d", line)
		}
		frames = append(frames, bytes.Clone(data))
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(frames) == 0 {
		return nil, errors.New("empty recording")
	}
	return frames, nil
}

func replay(conn *websocket.Conn, frames [][]byte, rate, repeat int) error {
	start := time.Now()
	var sent int64
	for pass := 0; repeat == 0 || pass < repeat; pass++ {
		for _, frame := range frames {
			if rate > 0 {
				due := time.Duration(float64(sent) / float64(rate) * float64(time.Second))
				time.Sleep(due - time.Since(start))
			}
			if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
				return err
			}
			if err := conn.WriteMessage(websocket.TextMessage, frame); err != nil {
				return err
			}
			sent++
		}
	}
	log.Printf("sent %d frames in %s", sent, time.Since(start))
	return conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "done"), time.Now().Add(time.Second))
}
