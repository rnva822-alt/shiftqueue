// Package dashboard bundles the local operator console with the API binary.
package dashboard

import (
	"embed"
	"io/fs"
)

//go:embed index.html dashboard.css dashboard.js mark.svg
var assets embed.FS

// Files serves the dashboard assets at the root of an HTTP file server.
func Files() fs.FS {
	return assets
}
