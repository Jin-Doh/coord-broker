package mcpserver

import (
	_ "embed"
	"os"
	"strings"
)

const (
	boardResourceURI  = "ui://coord-broker/board.html"
	boardResourceMIME = "text/html;profile=mcp-app"
)

//go:embed ui_dist/board.html
var embeddedBoardHTML string

func loadBoardHTML() (string, error) {
	if override := strings.TrimSpace(os.Getenv("COORD_BROKER_APP_HTML")); override != "" {
		b, err := os.ReadFile(override)
		if err != nil {
			return "", err
		}
		return string(b), nil
	}
	return embeddedBoardHTML, nil
}
