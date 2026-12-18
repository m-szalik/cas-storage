// Command cas-storage is a thin, content-addressed file store on a local
// directory. The id of a stored object is the SHA-256 of its content.
package main

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/m-szalik/goutils"

	"github.com/m-szalik/cas-storage/cas"
)

// version is set at build time (-ldflags "-X main.version=...").
var version = "dev"

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(log) // the stores log their opening (catalog build) through it
	cas.Version = version

	root := goutils.Env("STORAGE_DIR", "/data")
	addr := goutils.Env("LISTEN_ADDR", ":8080")
	// GET /metrics of every namespace, without a key, for Prometheus; off
	// when empty. Never expose it outside the cluster.
	metricsAddr := goutils.Env("METRICS_ADDR", "")
	// DELETE /objects/{hash} only where objects are pruned; by default every
	// object is kept.
	allowDelete := goutils.Env("STORAGE_ALLOW_DELETE", false)
	// Store text, XML, HTML and JSON objects gzipped; the objects already on
	// disk are compressed in the background at start.
	compress := goutils.Env("STORAGE_COMPRESS", false)

	// API keys and namespaces; without the file every request is denied.
	cfgPath := goutils.Env("STORAGE_CONFIG", "/etc/cas-storage/config.yaml")

	cfg, err := cas.ReadConfig(cfgPath)
	if errors.Is(err, fs.ErrNotExist) {
		log.Warn("config file not found, every request is denied", "config", cfgPath)
		cfg, err = cas.Config{}, nil
	}
	if err != nil {
		log.Error("load config", "err", err)
		os.Exit(1)
	}
	// The namespaces are set up here; their databases open (a later
	// version's is refused), migrate and get counted once the server listens
	// (Prepare below).
	auth, err := cfg.OpenDeferred(root, compress)
	if err != nil {
		log.Error("load config", "config", cfgPath, "err", err)
		os.Exit(1)
	}
	if auth.KeyCount() == 0 {
		log.Warn("no API keys configured, every request is denied", "config", cfgPath)
	}

	srv := &http.Server{
		Addr:              addr,
		Handler:           cas.Handler(auth, log, allowDelete),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	// Each namespace gets its background work once it is ready.
	ready := func(name string, store *cas.Store) {
		nsLog := log.With("namespace", name)
		nsLog.Info("namespace ready")
		// Each backend tells, in its info.txt, whose files it holds.
		go store.WriteInfo(name, host, nsLog)
		// After an unclean shutdown, blobs left without a catalog record are
		// removed. The mover keeps every object on the backend its labels
		// and size place it on.
		go func() {
			if err := store.CollectOrphans(ctx, nsLog); err != nil && ctx.Err() == nil {
				nsLog.Error("collect orphan blobs", "err", err)
			}
		}()
		go store.RunMover(ctx, nsLog, auth.MoveScanInterval)
		// Objects small enough to be kept inline (stored before inlining
		// existed, or before inline_max_size grew) move into the catalog
		// database, when inline_max_size changed.
		go func() {
			if err := store.MoveInline(ctx, nsLog); err != nil && ctx.Err() == nil {
				nsLog.Error("move small objects inline", "err", err)
			}
		}()
		if compress {
			go func() {
				if err := store.CompressExisting(ctx, nsLog); err != nil && ctx.Err() == nil {
					nsLog.Error("compress existing objects", "err", err)
				}
			}()
		}
	}

	// The namespaces get ready, side by side, while the server listens: until
	// then each answers its status (with the tasks "open" and "migrate") and
	// 503 to the rest. A namespace that cannot get ready stops the server.
	prepared := make(chan struct{})
	go func() {
		defer close(prepared)
		if err := auth.Prepare(ctx, log, ready); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Error("prepare namespaces", "err", err)
			_ = auth.Close()
			os.Exit(1)
		}
		// Change-log entries older than the retention go at start and
		// daily; incremental backups from older tokens are refused then.
		for {
			for name, store := range auth.Namespaces {
				if n, err := store.TrimLog(time.Now().Add(-cas.LogRetention)); err != nil {
					log.Error("trim change log", "namespace", name, "err", err)
				} else if n > 0 {
					log.Info("change log trimmed", "namespace", name, "entries", n)
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(24 * time.Hour):
			}
		}
	}()

	go func() {
		log.Info("cas-storage listening", "version", version, "addr", addr, "dir", root, "config", cfgPath,
			"namespaces", len(auth.Namespaces), "allow_delete", allowDelete, "compress", compress)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("serve", "err", err)
			os.Exit(1)
		}
	}()

	var metricsSrv *http.Server
	if metricsAddr != "" {
		metricsSrv = &http.Server{Addr: metricsAddr, Handler: cas.MetricsHandler(auth), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			log.Info("metrics listening", "addr", metricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("serve metrics", "err", err)
				os.Exit(1)
			}
		}()
	}

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("shutdown", "err", err)
	}
	if metricsSrv != nil {
		_ = metricsSrv.Shutdown(shutdownCtx)
	}
	<-prepared // stops at the next migration step
	if err := auth.Close(); err != nil {
		log.Error("close stores", "err", err)
	}
	log.Info("cas-storage stopped")
}
