package cmd

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"events/app/alert"
	"events/app/backtest"
	"events/app/daily"
	"events/app/datasource/twelvedata"
	"events/app/engine"
	"events/app/eval"
	"events/app/feed"
	"events/app/market"
	"events/app/news"
	"events/app/openapi"
	"events/app/platform/config"
	rt "events/app/platform/runtime"
	"events/app/platform/server"
	"events/app/platform/sqlite"
	"events/app/rule"
	"events/app/store"
	"events/app/ui"
)

func serveCmd() *cobra.Command {
	var dbPath, pprofAddr, feedURL, kind, journalDir string
	var segment int64
	var prealloc bool
	var syncEvery time.Duration
	var l server.Listen
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the alert engine API and market feed",
		RunE: func(cmd *cobra.Command, _ []string) error {
			config.LoadDotEnv(".env")
			if journalDir == "" {
				journalDir = filepath.Join(filepath.Dir(dbPath), "journal")
			}
			if l.TLSDir == "" {
				l.TLSDir = filepath.Join(filepath.Dir(dbPath), "certs")
			}
			return serve(cmd.Context(), l, dbPath, pprofAddr, feedURL, store.Kind(kind), journalDir, segment, prealloc, syncEvery)
		},
	}
	cmd.Flags().StringVar(&l.Addr, "addr", ":8080", "API listen address (HTTPS with --tls-host, e.g. :443)")
	cmd.Flags().StringVar(&l.TLSHost, "tls-host", "", "serve HTTPS for this host name with a Let's Encrypt certificate (empty: plain HTTP)")
	cmd.Flags().StringVar(&l.TLSDir, "tls-dir", "", "where certificates are kept (default: \"certs\" next to --db)")
	cmd.Flags().StringVar(&l.HTTPAddr, "http-addr", ":80", "with --tls-host: plain HTTP address for ACME challenges and redirects to HTTPS")
	cmd.Flags().StringVar(&dbPath, "db", "events.db", "SQLite database path")
	cmd.Flags().StringVar(&pprofAddr, "pprof", "localhost:6060", "pprof listen address (empty disables)")
	cmd.Flags().StringVar(&feedURL, "feed", "", "WebSocket URL (default: Twelve Data using TD_API_KEY; \"off\" disables)")
	cmd.Flags().StringVar(&kind, "store", "sqlite", "where alerts and engine state live: sqlite or journal (rules are always in SQLite; switching needs an empty start)")
	cmd.Flags().StringVar(&journalDir, "journal", "", "journal directory (default: \"journal\" next to --db)")
	cmd.Flags().Int64Var(&segment, "segment-size", 0, "journal segment size in bytes (default 64 MiB)")
	cmd.Flags().BoolVar(&prealloc, "journal-preallocate", false, "zero-fill each new journal segment so appends sync data only (faster commits, a pause of one segment write per segment)")
	cmd.Flags().DurationVar(&syncEvery, "journal-sync-every", 0, "acknowledge a commit once written and fsync the journal at this interval (e.g. 5ms): nothing is lost on kill -9, the last interval can be lost on power failure; 0 fsyncs before every acknowledgement")
	return cmd
}

func serve(ctx context.Context, l server.Listen, dbPath, pprofAddr, feedURL string, kind store.Kind, journalDir string, segment int64, prealloc bool, syncEvery time.Duration) error {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := sqlite.Open(dbPath)
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer func() { _ = db.Close() }()

	budget := twelvedata.NewBudget(590, 40)
	td := twelvedata.New(twelvedata.Config{APIKey: os.Getenv("TD_API_KEY"), Limiter: budget})
	st, err := store.Open(ctx, kind, db, store.JournalOptions{Dir: journalDir, SegmentSize: segment, Preallocate: prealloc, SyncEvery: syncEvery, OnFail: func(err error) {
		// What reached the disk is unknown: stop, and recover from the journal on restart.
		log.Error("journal write failed, exiting", "err", err)
		os.Exit(1)
	}})
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	eng := engine.New(st, log, runtime.NumCPU())
	if os.Getenv("TD_API_KEY") != "" {
		eng.Candles = market.NewTDSource(td)
	}
	eng.Start()
	// Cancel first: the feed worker and requests stop sending before the engine closes.
	defer func() {
		stop()
		eng.Stop()
	}()
	go eng.LogStats(ctx, time.Minute)

	if feedURL == "" {
		feedURL = "wss://ws.twelvedata.com/v1/quotes/price?apikey=" + os.Getenv("TD_API_KEY")
	}
	worker := feed.NewWorker(feedURL, eng, log)
	rules := rule.NewRepository(db)
	stored, err := rules.All(ctx)
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}
	state, err := st.Load(ctx)
	if err != nil {
		return fmt.Errorf("load state: %w", err)
	}
	live, err := rules.IDs(ctx)
	if err != nil {
		return fmt.Errorf("load rule ids: %w", err)
	}
	if gone := state.Orphans(live); len(gone) > 0 {
		if err := st.Commit(ctx, &store.Batch{DeleteRules: gone}); err != nil {
			return fmt.Errorf("drop state of deleted rules: %w", err)
		}
	}
	eng.Load(stored, state.RuleStates)
	for _, s := range stored {
		if s.Rule.Mode == rule.Stream {
			worker.Subscribe(s.Rule.Symbols)
		}
	}
	if feedURL != "off" {
		go worker.Run(ctx)
	}

	evalSvc := eval.NewService(eng)
	evalSvc.Load(state.Symbols)

	dailySvc := daily.NewService(td, nil)
	dailyWorker := daily.NewWorker(dailySvc, daily.NewRepository(st), log, daily.Config{Credits: budget.Stats})
	if err := dailyWorker.Load(ctx, stored); err != nil {
		return fmt.Errorf("load daily rules: %w", err)
	}
	go dailyWorker.Run(ctx)
	newsWorker := news.NewWorker(td, dailySvc, news.NewRepository(st), log, news.Config{})
	if err := newsWorker.Load(ctx, stored); err != nil {
		return fmt.Errorf("load news rules: %w", err)
	}
	go newsWorker.Run(ctx)

	router := server.New(log)
	api := router.Group("/")
	rule.NewController(rule.NewService(rules, &rt.Runtime{Engine: eng, Feed: worker, Daily: dailyWorker, News: newsWorker, Store: st, Log: log})).Register(api)
	alert.NewController(st).Register(api)
	eval.NewController(evalSvc).Register(api)
	openapi.NewController().Register(api)
	ui.NewController().Register(api)
	backtest.NewController(backtest.NewService(rules, td)).Register(api)

	if pprofAddr != "" {
		go func() { _ = http.ListenAndServe(pprofAddr, nil) }()
	}
	log.Info("serving", "db", dbPath, "store", kind)
	return server.Run(ctx, log, router, l)
}
