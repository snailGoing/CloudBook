package httpapi

import (
	"embed"
	"net/http"
	"strings"
)

//go:embed demo/*
var demoAssets embed.FS

var demoContentTypes = map[string]string{
	"index.html":        "text/html; charset=utf-8",
	"app.css":           "text/css; charset=utf-8",
	"app.mjs":           "text/javascript; charset=utf-8",
	"sync.mjs":          "text/javascript; charset=utf-8",
	"default-cover.png": "image/png",
}

// WithDemoUI enables the embedded development synchronization console.
func WithDemoUI(enabled bool) HandlerOption {
	return func(handler *handler) {
		handler.demoUIEnabled = enabled
	}
}

func (h *handler) serveDemo(response http.ResponseWriter, request *http.Request) {
	if !h.demoUIEnabled {
		h.writeErrorCode(response, request, http.StatusNotFound, "NOT_FOUND")
		return
	}

	name := strings.TrimPrefix(request.URL.Path, "/demo/")
	if request.URL.Path == "/demo" || name == "" {
		name = "index.html"
	}
	contentType, allowed := demoContentTypes[name]
	if !allowed {
		h.writeErrorCode(response, request, http.StatusNotFound, "NOT_FOUND")
		return
	}
	content, err := demoAssets.ReadFile("demo/" + name)
	if err != nil {
		h.writeErrorCode(response, request, http.StatusNotFound, "NOT_FOUND")
		return
	}
	response.Header().Set("Content-Type", contentType)
	response.Header().Set("X-Content-Type-Options", "nosniff")
	if name == "index.html" {
		response.Header().Set("Cache-Control", "no-cache")
	} else {
		response.Header().Set("Cache-Control", "public, max-age=300")
	}
	_, _ = response.Write(content)
}
