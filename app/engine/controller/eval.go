package controller

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/xorwise/twelvedata-hackathon/app/engine"
)

type instant time.Time

func (stamp *instant) UnmarshalText(text []byte) error {
	if len(text) < 20 || text[13] != ':' || text[19] == ',' {
		return errors.New("timestamp: expected RFC 3339, for example 2026-12-12T10:00:00.123Z")
	}
	if text[19] == '.' && len(text) > 30 {
		for _, digit := range text[29:] {
			if digit < '0' || digit > '9' {
				break
			}
			if digit != '0' {
				return errors.New("timestamp: precision finer than one nanosecond is not supported")
			}
		}
	}
	if text[len(text)-1] != 'Z' {
		zone := text[len(text)-6:]
		if zone[1] > '2' || zone[1] == '2' && zone[2] > '3' || zone[4] > '5' {
			return errors.New("timestamp: expected UTC or a signed offset up to 23:59")
		}
	}
	if err := (*time.Time)(stamp).UnmarshalText(text); err != nil {
		return errors.New("timestamp: expected a valid RFC 3339 date and time")
	}
	return nil
}

type inputTick struct {
	Symbol string  `json:"symbol"`
	Time   instant `json:"timestamp"`
	Price  float64 `json:"price"`
}

func (input inputTick) tick() engine.Tick {
	return engine.Tick{Symbol: input.Symbol, Time: time.Time(input.Time), Price: input.Price}
}

func readTicks(input io.Reader, size int64) ([]engine.Tick, error) {
	decoder := jsontext.NewDecoder(input, json.RejectUnknownMembers(true))
	for _, expected := range []jsontext.Kind{'{', '"', '['} {
		token, err := decoder.ReadToken()
		if err != nil {
			return nil, fmt.Errorf("invalid JSON body: %.512w", err)
		}
		if token.Kind() != expected || expected == '"' && token.String() != "ticks" {
			return nil, errors.New(`expected {"ticks":[...]} with one non-empty array`)
		}
	}
	ticks := make([]engine.Tick, 0, min(1<<19, max(1, size/72)))
	var entry inputTick
	for decoder.PeekKind() != ']' {
		pos := len(ticks)
		if pos == 1<<19 {
			return nil, errors.New("ticks: maximum 524288 ticks per request")
		}
		entry = inputTick{}
		if err := json.UnmarshalDecode(decoder, &entry); err != nil {
			return nil, fmt.Errorf("ticks[%d]: %.512w", pos, err)
		}
		if entry.Symbol == "" {
			return nil, fmt.Errorf("ticks[%d]: symbol: expected an EVAL: instrument", pos)
		}
		ticks = append(ticks, entry.tick())
	}
	for _, expected := range []jsontext.Kind{']', '}'} {
		if token, err := decoder.ReadToken(); err != nil || token.Kind() != expected {
			return nil, errors.New("invalid JSON body: close the ticks array and provide no additional fields")
		}
	}
	if _, err := decoder.ReadToken(); err != io.EOF {
		return nil, errors.New("body must contain exactly one JSON object within 32 MiB")
	}
	if len(ticks) == 0 {
		return nil, errors.New("ticks must be a non-empty array")
	}
	return ticks, nil
}

func (api API) evalHandler() gin.HandlerFunc {
	writer := evalWriter{core: api.Engine}
	return func(request *gin.Context) {
		body := http.MaxBytesReader(request.Writer, request.Request.Body, 32<<20)
		ticks, err := readTicks(body, request.Request.ContentLength)
		if err != nil {
			problem(request, 400, err.Error())
			return
		}
		ctx := request.Request.Context()
		if err := writer.submit(ctx, ticks); err != nil {
			if ctx.Err() == nil {
				failure(request, err)
			}
			return
		}
		request.JSON(200, gin.H{"accepted": len(ticks)})
	}
}
