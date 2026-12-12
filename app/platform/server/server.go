package server

import (
	"log/slog"
	"time"

	"github.com/gin-gonic/gin"
)

// New builds the router with an explicit middleware chain.
func New(log *slog.Logger) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(requestLog(log), recoverer(log))
	return r
}

func requestLog(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		lvl := slog.LevelInfo
		if c.Writer.Status() >= 500 || len(c.Errors) > 0 {
			lvl = slog.LevelError
		}
		log.Log(c.Request.Context(), lvl, "request",
			"method", c.Request.Method, "path", c.Request.URL.Path, "status", c.Writer.Status(),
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
