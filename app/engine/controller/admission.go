package controller

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

func deadline(duration time.Duration) gin.HandlerFunc {
	return func(request *gin.Context) {
		ctx, cancel := context.WithTimeout(request.Request.Context(), duration)
		defer cancel()
		request.Request = request.Request.WithContext(ctx)
		request.Next()
	}
}

func timeout(request *gin.Context) {
	if request.Request.Context().Err() == context.DeadlineExceeded {
		request.Header("Retry-After", "1")
		problem(request, http.StatusServiceUnavailable, "request timed out; retry later or reduce the number of symbols")
	} else {
		request.Abort()
	}
}

func bounded(parallel, waiting int) gin.HandlerFunc {
	admitted := make(chan struct{}, parallel+waiting)
	active := make(chan struct{}, parallel)
	return func(request *gin.Context) {
		select {
		case admitted <- struct{}{}:
			defer func() { <-admitted }()
		default:
			request.Header("Retry-After", "1")
			problem(request, http.StatusServiceUnavailable, "request queue is full; retry after one second")
			return
		}
		select {
		case active <- struct{}{}:
			defer func() { <-active }()
		case <-request.Request.Context().Done():
			timeout(request)
			return
		}
		if request.Request.Context().Err() != nil {
			timeout(request)
			return
		}
		request.Next()
	}
}

func evalAdmission() gin.HandlerFunc {
	regular, bulk := bounded(8, 128), bounded(1, 16)
	return func(request *gin.Context) {
		if size := request.Request.ContentLength; size < 0 || size > 256<<10 {
			bulk(request)
		} else {
			regular(request)
		}
	}
}
