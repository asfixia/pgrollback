package gui

import (
	_ "embed"
	"strings"

	"github.com/asfixia/pgrollback/internal/tray"
)

const apiBasePlaceholder = "__API_BASE__"
const faviconPlaceholder = "__FAVICON_DATA_URI__"

// The page is edited as plain files in static/ and served as one document, so it needs no
// extra routes and the page test can read its single <script>.
var (
	//go:embed static/index.html
	pageHTML string
	//go:embed static/app.css
	pageCSS string
	//go:embed static/app.js
	pageJS string
)

func apiBaseFrom(base string) string {
	if base != "" && base != "/" {
		return base + "/api"
	}
	return "/api"
}

// HTMLWithBase returns the GUI page with the API path prefix and favicon set.
func HTMLWithBase(base string) string {
	s := strings.Replace(pageHTML, "/*__CSS__*/", pageCSS, 1)
	s = strings.Replace(s, "/*__JS__*/", pageJS, 1)
	s = strings.ReplaceAll(s, apiBasePlaceholder, apiBaseFrom(base))
	return strings.ReplaceAll(s, faviconPlaceholder, tray.FaviconDataURI())
}

// HTML returns the GUI page for the default route (API at /api).
func HTML() string {
	return HTMLWithBase("")
}
