package controller

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
)

const (
	listChunk   = 32 << 10
	writeBudget = 5 * time.Second
)

type listStream struct {
	request *gin.Context
	chunk   bytes.Buffer
	started bool
}

func newList(request *gin.Context, prefix string) *listStream {
	request.Header("Content-Type", "application/json; charset=utf-8")
	stream := &listStream{request: request}
	stream.chunk.WriteString(prefix)
	return stream
}

func (stream *listStream) next() error {
	if stream.chunk.Len() >= listChunk {
		if err := stream.flush(); err != nil {
			return err
		}
	}
	if stream.started {
		stream.chunk.WriteByte(',')
	}
	stream.started = true
	return nil
}

func (stream *listStream) flush() error {
	ctx := stream.request.Request.Context()
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := time.Now().Add(writeBudget)
	if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
		deadline = end
	}
	writer := stream.request.Writer
	if err := http.NewResponseController(writer).SetWriteDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	data := stream.chunk.Bytes()
	if bytes.IndexByte(data, '<') >= 0 || bytes.IndexByte(data, '>') >= 0 || bytes.IndexByte(data, '&') >= 0 || bytes.IndexByte(data, 0xe2) >= 0 {
		var escaped bytes.Buffer
		json.HTMLEscape(&escaped, data)
		data = escaped.Bytes()
	}
	written, err := writer.Write(data)
	if written != len(data) && err == nil {
		err = io.ErrShortWrite
	}
	stream.chunk.Reset()
	return err
}

func (stream *listStream) finish(err error) {
	if err == nil {
		stream.chunk.WriteString("]}")
		err = stream.flush()
	}
	if err == nil {
		return
	}
	request := stream.request
	if request.Writer.Written() {
		if request.Request.Context().Err() == nil {
			slog.Error("aborted incomplete response", "route", request.FullPath(), "error", err)
		}
		panic(http.ErrAbortHandler)
	}
	if request.Request.Context().Err() != nil {
		timeout(request)
		return
	}
	failure(request, err)
}

func (stream *listStream) alert(alert repository.Alert) error {
	if err := stream.next(); err != nil {
		return err
	}
	stream.chunk.Grow(192 + len(alert.ID) + len(alert.RuleID) + len(alert.Symbol) + len(alert.Values))
	data := stream.chunk.AvailableBuffer()
	data, err := jsontext.AppendQuote(append(data, `{"alert_id":`...), alert.ID)
	if err != nil {
		return err
	}
	data, err = jsontext.AppendQuote(append(data, `,"rule_id":`...), alert.RuleID)
	if err != nil {
		return err
	}
	data, err = jsontext.AppendQuote(append(data, `,"symbol":`...), alert.Symbol)
	if err != nil {
		return err
	}
	data = alert.Triggered.AppendFormat(append(data, `,"triggered_at":"`...), time.RFC3339Nano)
	data = alert.Detected.AppendFormat(append(data, `","detected_at":"`...), time.RFC3339Nano)
	data = append(data, `","values":`...)
	data = append(data, alert.Values...)
	stream.chunk.Write(append(data, '}', '\n'))
	return nil
}

func inboxAdmission() gin.HandlerFunc {
	recent, bulk := bounded(6, 64), bounded(5, 192)
	return func(request *gin.Context) {
		limit, err := strconv.Atoi(request.DefaultQuery("limit", "0"))
		if err != nil || limit < 0 || limit > 100000 {
			problem(request, 400, "limit: expected 0 (unlimited) to 100000")
			return
		}
		request.Set("limit", limit)
		if limit > 0 && limit <= 100 {
			recent(request)
		} else {
			bulk(request)
		}
	}
}

func (api API) alerts(request *gin.Context) {
	var since time.Time
	err := (*instant)(&since).UnmarshalText([]byte(request.DefaultQuery("since", "1970-01-01T00:00:00Z")))
	if err != nil || since.Year() < 1678 || since.Year() > 2261 {
		problem(request, 400, "since: expected RFC 3339 with nanosecond precision, for example 2026-12-12T10:00:00Z")
		return
	}
	stream := newList(request, `{"alerts":[`)
	err = api.Engine.Inbox(request.Request.Context(), request.Param("user"), since, request.GetInt("limit"), stream.alert)
	stream.finish(err)
}
