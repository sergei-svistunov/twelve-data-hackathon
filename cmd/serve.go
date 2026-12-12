package cmd

import (
	"context"
	"errors"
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
	var addr, dbPath, pprofAddr, feedURL, kind, journalDir string
	var segment int64
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the alert engine API and market feed",
		RunE: func(cmd *cobra.Command, _ []string) error {
			config.LoadDotEnv(".env")
			if journalDir == "" {
				journalDir = filepath.Join(filepath.Dir(dbPath), "journal")
			}
			return serve(cmd.Context(), addr, dbPath, pprofAddr, feedURL, store.Kind(kind), journalDir, segment)
		},
	}
	cmd.Flags().StringVar(&addr, "addr", ":8080", "HTTP listen address")
	cmd.Flags().StringVar(&dbPath, "db", "events.db", "SQLite database path")
	cmd.Flags().StringVar(&pprofAddr, "pprof", "localhost:6060", "pprof listen address (empty disables)")
	cmd.Flags().StringVar(&feedURL, "feed", "", "WebSocket URL (default: Twelve Data using TD_API_KEY; \"off\" disables)")
	cmd.Flags().StringVar(&kind, "store", "sqlite", "where alerts and engine state live: sqlite or journal (rules are always in SQLite; switching needs an empty start)")
	cmd.Flags().StringVar(&journalDir, "journal", "", "journal directory (default: \"journal\" next to --db)")
	cmd.Flags().Int64Var(&segment, "segment-size", 0, "journal segment size in bytes (default 64 MiB)")
	return cmd
}

func serve(ctx context.Context, addr, dbPath, pprofAddr, feedURL string, kind store.Kind, journalDir string, segment int64) error {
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
	st, err := store.Open(ctx, kind, db, store.JournalOptions{Dir: journalDir, SegmentSize: segment, OnFail: func(err error) {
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
	live := make(map[string]bool, len(stored))
	for _, s := range stored {
		live[s.Rule.ID] = true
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

	srv := &http.Server{Addr: addr, Handler: router, ReadHeaderTimeout: 5 * time.Second}
	if pprofAddr != "" {
		go func() { _ = http.ListenAndServe(pprofAddr, nil) }()
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("listening", "addr", addr, "db", dbPath, "store", kind)
	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}
