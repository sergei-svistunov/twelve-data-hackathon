// Package openapi serves the machine-readable description of the API and
// Swagger UI over it at /swagger.
package openapi

import (
	"embed"
	"io/fs"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed openapi.json
var spec []byte

// swagger is swagger-ui-dist (Apache-2.0, see swagger/LICENSE): only the
// bundle and its stylesheet, plus our page and its initializer.
//
//go:embed swagger
var swagger embed.FS

type Controller struct{}

func NewController() *Controller { return &Controller{} }

func (Controller) Register(g *gin.RouterGroup) {
	g.GET("/openapi.json", func(c *gin.Context) {
		c.Data(http.StatusOK, "application/json; charset=utf-8", spec)
	})
	assets, err := fs.Sub(swagger, "swagger")
	if err != nil {
		panic(err)
	}
	page, err := fs.ReadFile(assets, "index.html")
	if err != nil {
		panic(err)
	}
	g.GET("/swagger", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", page)
	})
	g.StaticFS("/swagger/assets", http.FS(assets))
}
