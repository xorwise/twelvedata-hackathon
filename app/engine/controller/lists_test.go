package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
)

func seedInbox(test *testing.T, file *repository.File) {
	test.Helper()
	values := []byte(`{"title":"<open>&close>` + "\u2028\u2029" + `","price":123.5}`)
	_, err := file.Exec(`WITH RECURSIVE seq(num) AS (SELECT 1 UNION ALL SELECT num + 1 FROM seq WHERE num < 520)
		INSERT INTO alerts(owner,rule_id,symbol,triggered,detected,details)
		SELECT 'demo', ?, 'EVAL:A', 123456789, 1010000000 + num, ? FROM seq`, "r\"<>&\t\n\u2028", values)
	if err != nil {
		test.Fatal(err)
	}
}

func TestInboxStreamMatchesEncoder(test *testing.T) {
	api, file := testAPI(test)
	seedInbox(test, file)
	var expected bytes.Buffer
	expected.WriteString(`{"alerts":[`)
	encoder := json.NewEncoder(&expected)
	count := 0
	err := api.Engine.Inbox(test.Context(), "demo", time.Unix(0, 0), 0, func(alert repository.Alert) error {
		if count != 0 {
			expected.WriteByte(',')
		}
		count++
		return encoder.Encode(alert)
	})
	if err != nil {
		test.Fatal(err)
	}
	expected.WriteString("]}")
	public := client{handler: api.Router()}
	if got := public.do(test, "GET", alertsPath, "", 200); count != 520 || got != expected.String() {
		test.Fatalf("expected 520 correctly escaped alerts, got %d from database, HTTP prefix %.250s", count, got)
	}
}

func TestInboxAbortsDamagedResponse(test *testing.T) {
	api, file := testAPI(test)
	seedInbox(test, file)
	public := client{handler: api.Router()}
	if _, err := file.Exec(`UPDATE alerts SET details=x'01' WHERE id=400`); err != nil {
		test.Fatal(err)
	}
	response := httptest.NewRecorder()
	func() {
		defer func() {
			if recovered := recover(); recovered != http.ErrAbortHandler {
				test.Fatalf("expected http.ErrAbortHandler to reach net/http, got %v", recovered)
			}
		}()
		public.handler.ServeHTTP(response, httptest.NewRequest("GET", alertsPath, nil))
	}()
	if response.Body.Len() < listChunk || json.Valid(response.Body.Bytes()) || strings.Contains(response.Body.String(), `"error"`) {
		test.Fatalf("unexpected partial stream: %.250s", response.Body)
	}
	if _, err := file.Exec(`UPDATE alerts SET details=x'01' WHERE id=1`); err != nil {
		test.Fatal(err)
	}
	public.do(test, "GET", alertsPath, "", 503)
}

type slowListWriter struct {
	*httptest.ResponseRecorder
	entered  chan<- time.Time
	release  <-chan struct{}
	deadline time.Time
}

func (writer *slowListWriter) SetWriteDeadline(deadline time.Time) error {
	writer.deadline = deadline
	return nil
}

func (writer *slowListWriter) Write(data []byte) (int, error) {
	if writer.entered != nil {
		writer.entered <- writer.deadline
		writer.entered = nil
		<-writer.release
	}
	return writer.ResponseRecorder.Write(data)
}

func TestInboxReservesRecentReadDuringSlowExports(test *testing.T) {
	api, file := testAPI(test)
	seedInbox(test, file)
	router := api.Router()
	entered, release := make(chan time.Time, 5), make(chan struct{})
	var workers sync.WaitGroup
	defer workers.Wait()
	defer close(release)
	for range cap(entered) {
		workers.Go(func() {
			response := &slowListWriter{ResponseRecorder: httptest.NewRecorder(), entered: entered, release: release}
			router.ServeHTTP(response, httptest.NewRequest("GET", alertsPath, nil))
		})
	}
	ctx, cancel := context.WithTimeout(test.Context(), 3*time.Second)
	defer cancel()
	for range cap(entered) {
		select {
		case deadline := <-entered:
			if remaining := time.Until(deadline); remaining <= 0 || remaining > writeBudget {
				test.Fatalf("invalid write budget %s", remaining)
			}
		case <-ctx.Done():
			test.Fatal("exports never entered the response writer")
		}
	}
	if inUse := file.Stats().InUse; inUse != 0 {
		test.Fatalf("slow clients pinned %d database connections", inUse)
	}
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequestWithContext(ctx, "GET", alertsPath+"?limit=1", nil))
	if response.Code != 200 || !strings.Contains(response.Body.String(), `"alert_id":"a520"`) {
		test.Fatalf("small read blocked behind exports: %d %s", response.Code, response.Body)
	}
}
