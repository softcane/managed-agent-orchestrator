// Command simulator serves fixture-only provider APIs for the deployed journey.
package main

import (
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/softcane/managed-agent-orchestrator/test/team/sim"
)

func main() {
	backend, err := sim.GitBackend()
	if err != nil {
		log.Fatal("fixture Git server is unavailable")
	}
	mux := http.NewServeMux()
	mux.Handle("/git/", sim.GitRemote{Directory: "/fixture-repositories", Backend: backend})
	mux.Handle("/", &sim.Simulator{})
	server := &http.Server{
		Addr:              ":8443",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	if err := server.ListenAndServeTLS("/tls/tls.crt", "/tls/tls.key"); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal("fixture HTTPS server failed")
	}
}
