package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/xorwise/twelvedata-hackathon/app/engine"
	"github.com/xorwise/twelvedata-hackathon/app/rule"
	"github.com/xorwise/twelvedata-hackathon/web"
)

type API struct {
	Engine   *engine.Engine
	Backtest func(context.Context, *rule.Plan, int) ([]engine.Hit, error)
	Status   func() any
}

func (api API) Router() *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.RedirectTrailingSlash = false
	_ = router.SetTrustedProxies(nil)
	origins := http.NewCrossOriginProtection()
	router.Use(recoverRequest, func(request *gin.Context) {
		request.Header("X-Content-Type-Options", "nosniff")
		request.Header("Cache-Control", "no-store")
		request.Header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'; base-uri 'none'")
		if err := origins.Check(request.Request); err != nil {
			problem(request, 403, "cross-origin browser writes are not supported")
			return
		}
		request.Next()
	})
	router.GET("/healthz", func(request *gin.Context) { request.Data(200, "application/json", []byte("{\"status\":\"ok\"}\n")) })
	router.GET("/openapi.json", func(request *gin.Context) { request.Data(200, "application/json", openAPI) })
	router.GET("/status", func(request *gin.Context) {
		if api.Status != nil {
			request.JSON(200, api.Status())
			return
		}
		request.JSON(200, api.Engine.Stats())
	})
	router.GET("/", func(request *gin.Context) { request.FileFromFS("/", http.FS(web.FS)) })
	router.StaticFS("/static", http.FS(web.FS))
	inspect := bounded(4, 64)
	mutate := bounded(16, 128)
	router.POST("/eval/ticks", evalAdmission(), api.evalHandler())
	router.POST("/replay", inspect, replay)
	users := router.Group("/users/:user")
	users.Use(func(request *gin.Context) {
		user := request.Param("user")
		if len(user) > 256 || strings.TrimSpace(user) == "" {
			problem(request, 400, "user_id: expected between 1 and 256 bytes")
			return
		}
		request.Next()
	})
	users.POST("/rules", mutate, api.create)
	users.GET("/rules", deadline(115*time.Second), bounded(8, 128), api.rules)
	users.DELETE("/rules/:id", mutate, func(request *gin.Context) {
		if err := api.Engine.Delete(request.Param("user"), request.Param("id")); err != nil {
			failure(request, err)
			return
		}
		request.JSON(200, gin.H{"deleted": true})
	})
	users.GET("/rules/:id/backtest", deadline(115*time.Second), bounded(2, 128), api.backtest)
	users.GET("/rules/:id/trace", inspect, api.trace)
	users.POST("/rules/:id/compare", inspect, api.compare)
	users.GET("/alerts", deadline(115*time.Second), inboxAdmission(), api.alerts)
	router.NoRoute(func(request *gin.Context) { problem(request, 404, "unknown route; see /openapi.json") })
	return router
}

func recoverRequest(request *gin.Context) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if recovered == http.ErrAbortHandler {
				panic(http.ErrAbortHandler)
			}
			slog.Error("request panic", "route", request.FullPath(), "type", fmt.Sprintf("%T", recovered))
			if request.Writer.Written() {
				panic(http.ErrAbortHandler)
			}
			problem(request, 500, "unexpected server error")
		}
	}()
	request.Next()
}

func (api API) rules(request *gin.Context) {
	validator := request.GetHeader("If-None-Match")
	known := strings.TrimPrefix(validator, "W/")
	if len(known) >= 2 && known[0] == '"' && known[len(known)-1] == '"' {
		known = known[1 : len(known)-1]
	} else {
		known = ""
	}
	entries, version := api.Engine.RuleSnapshot(request.Param("user"), known)
	tag := `"` + version + `"`
	request.Header("ETag", tag)
	request.Header("Cache-Control", "private, no-cache")
	for candidate := range strings.SplitSeq(validator, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" || strings.TrimPrefix(candidate, "W/") == tag {
			request.Status(http.StatusNotModified)
			return
		}
	}
	stream := newList(request, `{"rules":[`)
	encoder := json.NewEncoder(&stream.chunk)
	for _, sub := range entries {
		if err := stream.next(); err != nil {
			stream.finish(err)
			return
		}
		if err := encoder.Encode(sub.Plan.Rule); err != nil {
			stream.finish(err)
			return
		}
	}
	stream.finish(nil)
}

func (api API) trace(request *gin.Context) {
	limit, err := strconv.Atoi(request.DefaultQuery("limit", "128"))
	if err != nil || limit < 1 || limit > 256 {
		problem(request, 400, "limit: expected an integer from 1 to 256")
		return
	}
	trace, err := api.Engine.Trace(request.Param("user"), request.Param("id"), request.Query("symbol"), limit)
	if err != nil {
		failure(request, err)
		return
	}
	request.JSON(200, trace)
}

func (api API) compare(request *gin.Context) {
	var input engine.Experiment
	if !read(request, &input, 1<<20) {
		return
	}
	result, err := api.Engine.Compare(request.Param("user"), request.Param("id"), input)
	if err != nil {
		failure(request, err)
		return
	}
	request.JSON(200, result)
}

func problem(request *gin.Context, status int, message string) {
	request.AbortWithStatusJSON(status, gin.H{"error": message})
}

func failure(request *gin.Context, err error) {
	switch {
	case errors.Is(err, engine.ErrInvalid):
		problem(request, 400, err.Error())
	case errors.Is(err, engine.ErrNotFound):
		problem(request, 404, err.Error())
	default:
		slog.Error("storage failure", "route", request.FullPath(), "error", err)
		problem(request, 503, "storage unavailable; check the engine log before retrying")
	}
}

func read(request *gin.Context, body any, limit int64) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(request.Writer, request.Request.Body, limit))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(body); err != nil {
		problem(request, 400, "invalid JSON body: "+err.Error())
		return false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		problem(request, 400, "body must contain exactly one JSON object")
		return false
	}
	return true
}

func (api API) create(request *gin.Context) {
	var input rule.Rule
	if !read(request, &input, 1<<20) {
		return
	}
	id, err := api.Engine.Create(request.Param("user"), input.ForSubmission())
	if err != nil {
		failure(request, err)
		return
	}
	request.JSON(201, gin.H{"rule_id": id})
}

func replay(request *gin.Context) {
	var input struct {
		Rule  rule.Rule   `json:"rule"`
		Ticks []inputTick `json:"ticks"`
	}
	if !read(request, &input, 2<<20) {
		return
	}
	plan, err := rule.Compile(input.Rule)
	if err != nil {
		problem(request, 400, err.Error())
		return
	}
	ticks := make([]engine.Tick, len(input.Ticks))
	for index := range input.Ticks {
		ticks[index] = input.Ticks[index].tick()
	}
	frames, err := engine.Replay(plan, ticks)
	if err != nil {
		problem(request, 400, err.Error())
		return
	}
	request.JSON(200, gin.H{"frames": frames})
}

func (api API) backtest(request *gin.Context) {
	days, err := strconv.Atoi(request.DefaultQuery("days", "30"))
	if err != nil || days < 1 || days > 4998 {
		problem(request, 400, "days: expected an integer from 1 to 4998")
		return
	}
	sub, err := api.Engine.Find(request.Param("user"), request.Param("id"))
	if err != nil {
		failure(request, err)
		return
	}
	plan := sub.Plan
	if plan.Rule.Mode == "news" || (plan.Rule.Mode == "stream" && len(plan.Indicators) != 0) {
		problem(request, 400, "backtest needs a price or daily rule; use /replay for streaming indicators")
		return
	}
	for _, symbol := range plan.Rule.Symbols {
		if rule.IsEval(symbol) {
			problem(request, 400, "EVAL: symbols have no external history; use /replay")
			return
		}
	}
	if api.Backtest == nil {
		problem(request, 503, "historical data requires a configured Twelve Data source")
		return
	}
	ctx := request.Request.Context()
	hits, err := api.Backtest(ctx, plan, days)
	if ctx.Err() != nil {
		timeout(request)
		return
	}
	if errors.Is(err, engine.ErrInvalid) {
		failure(request, err)
		return
	}
	if err != nil {
		problem(request, 502, err.Error())
		return
	}
	if hits == nil {
		hits = []engine.Hit{}
	}
	request.JSON(200, gin.H{"alerts": hits})
}
