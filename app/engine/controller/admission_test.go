package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestBoundedAdmissionRejectsBeforeWorkAndRecovers(test *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	router.GET("/load", bounded(1, 0), func(request *gin.Context) {
		if request.Query("wait") == "1" {
			close(started)
			<-release
		}
		request.Status(http.StatusNoContent)
	})
	call := func(path string) *httptest.ResponseRecorder {
		reply := httptest.NewRecorder()
		router.ServeHTTP(reply, httptest.NewRequest("GET", path, nil))
		return reply
	}
	go func() {
		defer close(done)
		call("/load?wait=1")
	}()
	<-started
	busy := call("/load")
	close(release)
	<-done
	if busy.Code != 503 || busy.Header().Get("Retry-After") != "1" || !strings.Contains(busy.Body.String(), "queue is full") {
		test.Fatalf("expected retryable overload: %d %s", busy.Code, busy.Body)
	}
	if got := call("/load"); got.Code != 204 {
		test.Fatal("admission permit leaked")
	}
}

func TestBacktestDeadlineIncludesQueueing(test *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.GET("/test", deadline(10*time.Millisecond), bounded(0, 1), func(request *gin.Context) {
		test.Fatal("expired request started work")
	})
	for range 2 {
		reply := httptest.NewRecorder()
		router.ServeHTTP(reply, httptest.NewRequest("GET", "/test", nil))
		if reply.Code != http.StatusServiceUnavailable || !strings.Contains(reply.Body.String(), "timed out") {
			test.Fatalf("expected retryable deadline: %d %s", reply.Code, reply.Body)
		}
	}
}

func TestSlowBulkUploadCannotBlockSmallTicks(test *testing.T) {
	api, _ := testAPI(test)
	router := api.Router()
	ctx, cancel := context.WithCancel(test.Context())
	defer cancel()
	reader := &blockedBody{started: make(chan struct{}), ctx: ctx}
	request := httptest.NewRequest("POST", "/eval/ticks", reader).WithContext(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		router.ServeHTTP(httptest.NewRecorder(), request)
	}()
	<-reader.started
	const body = `{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2001-01-01T00:00:00Z"}]}`
	deadline := time.AfterFunc(3*time.Second, cancel)
	defer deadline.Stop()
	public := client{handler: router}
	public.do(test, "POST", "/eval/ticks", body, 200)
	if ctx.Err() != nil || api.Engine.Stats().Ticks != 1 {
		test.Fatal("slow upload blocked or corrupted the small request")
	}
	cancel()
	<-done
}

type blockedBody struct {
	started chan struct{}
	ctx     context.Context
}

func (body *blockedBody) Read([]byte) (int, error) {
	close(body.started)
	<-body.ctx.Done()
	return 0, body.ctx.Err()
}

func TestEvalStrictEnvelopeAndBrowserOrigin(test *testing.T) {
	api, _ := testAPI(test)
	public := client{handler: api.Router()}
	const tick = `{"symbol":"EVAL:A","price":1,"timestamp":"2001-01-01T00:00:00Z"}`
	const head = `{"ticks":[` + tick
	for _, tail := range []string{",null]}", `,{"timestamp":"broken"}]}`, `],"ticks":[]}`, `],"extra":true}`, `]} {}`, `]`, ``} {
		public.do(test, "POST", "/eval/ticks", head+tail, 400)
	}
	request := httptest.NewRequest("POST", "/eval/ticks", strings.NewReader(head+"]}"))
	request.Header.Set("Sec-Fetch-Site", "cross-site")
	reply := httptest.NewRecorder()
	public.handler.ServeHTTP(reply, request)
	if reply.Code != 403 || api.Engine.Stats().Ticks != 0 {
		test.Fatal("invalid or cross-site request mutated state")
	}
}
