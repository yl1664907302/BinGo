package api

import (
	"BinGo/internal/home"
	"net/http"

	"github.com/gin-gonic/gin"
)

func Home(c *gin.Context) {
	home.Home()
	c.String(http.StatusOK, "Hello, World!")
}
