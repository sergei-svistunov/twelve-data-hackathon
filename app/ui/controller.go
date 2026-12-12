// Package ui serves the embedded web interface.
package ui

import (
	"embed"
	"io/fs"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed static
var assets embed.FS

type Controller struct{}

func NewController() *Controller { return &Controller{} }

func (Controller) Register(g *gin.RouterGroup) {
	static, err := fs.Sub(assets, "static")
	if err != nil {
		panic(err)
	}
	g.StaticFS("/static", http.FS(static))
	index, err := fs.ReadFile(static, "index.html")
	if err != nil {
		panic(err)
	}
	g.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", index)
	})
}
