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
	"events/app/ui"
)

func serveCmd() *cobra.Command {
	var addr, dbPath, pprofAddr, feedURL string
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the alert engine API and market feed",
		RunE: func(cmd *cobra.Command, _ []string) error {
			config.LoadDotEnv(".env")
			return serve(cmd.Context(), addr, dbPath, pprofAddr, feedURL)
		},
	}
	cmd.Flags().StringVar(&addr, "addr", ":8080", "HTTP listen address")
	cmd.Flags().StringVar(&dbPath, "db", "events.db", "SQLite database path")
	cmd.Flags().StringVar(&pprofAddr, "pprof", "localhost:6060", "pprof listen address (empty disables)")
	cmd.Flags().StringVar(&feedURL, "feed", "", "WebSocket URL (default: Twelve Data using TD_API_KEY; \"off\" disables)")
	return cmd
}

func serve(ctx context.Context, addr, dbPath, pprofAddr, feedURL string) error {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := sqlite.Open(dbPath)
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer func() { _ = db.Close() }()

	budget := twelvedata.NewBudget(590, 140)
	eng := engine.New(db, log, runtime.NumCPU())
	if key := os.Getenv("TD_API_KEY"); key != "" {
		src := market.NewTDSource(key)
		src.Limiter = budget.Background()
		eng.Candles = src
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
	if err := eng.Load(ctx, rules); err != nil {
		return fmt.Errorf("load rules: %w", err)
	}
	stored, err := rules.All(ctx)
	if err != nil {
		return err
	}
	for _, s := range stored {
		if s.Rule.Mode == rule.Stream {
			worker.Subscribe(s.Rule.Symbols)
		}
	}
	if feedURL != "off" {
		go worker.Run(ctx)
	}

	evalSvc := eval.NewService(eng, db)
	if err := evalSvc.Load(ctx); err != nil {
		return fmt.Errorf("load eval state: %w", err)
	}

	td := twelvedata.New(twelvedata.Config{APIKey: os.Getenv("TD_API_KEY"), Limiter: budget})
	dailySvc := daily.NewService(td, nil)
	dailyWorker := daily.NewWorker(dailySvc, daily.NewRepository(db), log, daily.Config{Credits: budget.Stats})
	if err := dailyWorker.Load(ctx, stored); err != nil {
		return fmt.Errorf("load daily rules: %w", err)
	}
	go dailyWorker.Run(ctx)
	newsWorker := news.NewWorker(td, dailySvc, news.NewRepository(db), log, news.Config{})
	if err := newsWorker.Load(ctx, stored); err != nil {
		return fmt.Errorf("load news rules: %w", err)
	}
	go newsWorker.Run(ctx)

	router := server.New(log)
	api := router.Group("/")
	rule.NewController(rule.NewService(rules, &rt.Runtime{Engine: eng, Feed: worker, Daily: dailyWorker, News: newsWorker})).Register(api)
	alert.NewController(alert.NewRepository(db)).Register(api)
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
	log.Info("listening", "addr", addr, "db", dbPath)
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
