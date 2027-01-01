// Command inference_router is a production-grade LLM inference router that
// proxies OpenAI-compatible and Anthropic requests to a set of configurable
// backends with circuit breaking, automatic failover, rate limiting, caching,
// and Prometheus metrics.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"inference_router/internal/config"
	"inference_router/internal/server"
)

func main() {
	var (
		configPath   = flag.String("config", "config.yaml", "path to the YAML configuration file")
		reloadEvery  = flag.Duration("reload", 10*time.Second, "config hot-reload poll interval; 0 disables")
		printVersion = flag.Bool("version", false, "print version and exit")
	)
	flag.Parse()

	if *printVersion {
		fmt.Println("inference_router " + version)
		return
	}

	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	server.Version = version
	log := server.NewLogger(os.Stderr, cfg.Logging.Level, cfg.Logging.JSON)
	log.Info("starting", "version", version, "config", *configPath)

	srv, err := server.New(cfg, log)
	if err != nil {
		log.Error("failed to initialise server", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Start the server in the background.
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ctx)
	}()

	// Wire config hot-reload. A nil channel (reload disabled) blocks forever
	// in the select below, effectively disabling the case.
	var (
		reloadCh  chan *config.Config
		stopWatch func()
	)
	if *reloadEvery > 0 {
		reloadCh = make(chan *config.Config, 1)
		stopWatch = config.Watch(*configPath, *reloadEvery, func(c *config.Config) {
			select {
			case reloadCh <- c:
			default:
			}
		}, func(err error) {
			log.Warn("config watch error", "err", err)
		})
		defer stopWatch()
	}

	for {
		select {
		case err := <-errCh:
			if err != nil {
				log.Error("server stopped", "err", err)
				os.Exit(1)
			}
			log.Info("server exited")
			return
		case c := <-reloadCh:
			if err := srv.Reload(c); err != nil {
				log.Warn("config reload failed; keeping previous config", "err", err)
				continue
			}
			log.Info("config reloaded")
		}
	}
}

// version is injected at build time via -ldflags.
var version = "devel"
