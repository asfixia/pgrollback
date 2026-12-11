//go:build notray

package tray

import (
	"os"
	"os/signal"
	"syscall"
)

// Run blocks until SIGINT or SIGTERM (servers, CI, containers have no tray), then calls onQuit.
func Run(guiURL string, postgresConnMasked string, onQuit func()) {
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	if onQuit != nil {
		onQuit()
	}
}
