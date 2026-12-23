// Package web holds the built dashboard. Run "make web" after changing it.
package web

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed dist
var files embed.FS

func Handler() http.Handler {
	dist, err := fs.Sub(files, "dist")
	if err != nil {
		panic(err) // dist is embedded, so this cannot happen
	}
	return http.FileServerFS(dist)
}
