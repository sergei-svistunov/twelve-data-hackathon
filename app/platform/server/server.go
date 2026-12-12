package server

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// New builds the router with an explicit middleware chain.
func New(log *slog.Logger) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.HandleMethodNotAllowed = true
	r.Use(requestLog(log), recoverer(log))
	r.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, gin.H{"error": fmt.Sprintf("no endpoint %s %s; the API is described at GET /openapi.json", c.Request.Method, c.Request.URL.Path)})
	})
	r.NoMethod(func(c *gin.Context) {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": fmt.Sprintf("method %s is not allowed on %s; see GET /openapi.json", c.Request.Method, c.Request.URL.Path)})
	})
	return r
}

// requestLog logs failed requests only: a line per request cost more CPU than
// handling a tick.
func requestLog(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		if c.Writer.Status() < 500 && len(c.Errors) == 0 {
			return
		}
		log.Error("request", "method", c.Request.Method, "path", c.Request.URL.Path, "status", c.Writer.Status(),
			"dur", time.Since(start), "errors", c.Errors.String())
	}
}

func recoverer(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if rec := recover(); rec != nil {
				log.Error("panic", "panic", rec, "path", c.Request.URL.Path)
				c.AbortWithStatusJSON(500, gin.H{"error": "internal error"})
			}
		}()
		c.Next()
	}
}
