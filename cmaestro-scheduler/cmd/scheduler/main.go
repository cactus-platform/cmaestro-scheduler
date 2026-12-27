// The Cactus scheduler: it decides when work begins, and the Cactus API runs it.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/config"
	"github.com/cactus-platform/cmaestro-scheduler/internal/run"
	"github.com/cactus-platform/cmaestro-scheduler/internal/server"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
	"github.com/cactus-platform/cmaestro-scheduler/internal/timer"
)

// grace is how long calls may go on when the scheduler has to stop. It leaves time
// for the rest within the 30 seconds of Kubernetes.
const grace = 20 * time.Second

func main() {
	if err := work(); err != nil {
		log.Fatal(err)
	}
}

func work() error {
	cfg, err := config.FromEnv()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(ctx, cfg.SQL, 10)
	if err != nil {
		return err
	}
	defer db.Pool.Close()
	if err := db.Migrate(ctx); err != nil {
		return err
	}

	// A call takes as long as its function, so only connecting has a time limit here.
	api := &cactus.Client{URL: cfg.API, Token: cfg.Token, HTTP: &http.Client{
		Transport:     &http.Transport{MaxIdleConnsPerHost: cfg.Workers, IdleConnTimeout: 90 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, // it would send the token elsewhere
	}}
	srv := (&server.Server{Store: db, Token: cfg.Token}).New(cfg.Addr)

	var wg sync.WaitGroup
	wg.Go(func() { (&timer.Timer{Store: db, API: api, Poll: cfg.Poll}).Run(ctx) })
	wg.Go(func() {
		(&run.Runner{Store: db, API: api, Workers: cfg.Workers, PerProject: cfg.PerProject, Keep: cfg.Keep}).Run(ctx, grace)
	})
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	log.Printf("scheduler: listening on %s, working for %s", cfg.Addr, cfg.API)

	select {
	case err = <-failed:
	case <-ctx.Done():
	}
	stop()
	log.Print("scheduler: stopping")
	end, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if e := srv.Shutdown(end); err == nil || errors.Is(err, http.ErrServerClosed) {
		err = e
	}
	wg.Wait()
	return err
}
