package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"events/internal/alerts"
	"events/internal/api"
	"events/internal/engine"
	"events/internal/feed"
	"events/internal/symbols"
)

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

func main() {
	pprofAddr := flag.String("pprof", "localhost:6060", "pprof listen address")
	addr := flag.String("addr", ":8080", "HTTP/UI listen address")
	shards := flag.Int("shards", runtime.NumCPU(), "engine shards (rounded up to power of two)")
	var feeds, subs multiFlag
	flag.Var(&feeds, "feed", "feed WebSocket URL (repeatable; one connection each)")
	flag.Var(&subs, "sub", "text message sent after each feed connect (repeatable)")
	heartbeat := flag.String("heartbeat", `{"action":"heartbeat"}`, "heartbeat message; empty disables")
	hbEvery := flag.Duration("heartbeat-every", 10*time.Second, "heartbeat interval")
	simSyms := flag.Int("sim", 0, "run an in-process simulated feed with N symbols")
	simRate := flag.Int("sim-rate", 10000, "simulated messages/sec per connection (0 = unlimited)")
	simConns := flag.Int("sim-conns", 1, "simulated feed connections")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pprofSrv := &http.Server{Addr: *pprofAddr, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := pprofSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("pprof: %v", err)
		}
	}()

	if *simSyms > 0 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			log.Fatal(err)
		}
		sim := &feed.Sim{Symbols: feed.SimSymbols(*simSyms), Rate: *simRate}
		go http.Serve(ln, sim)
		for range *simConns {
			feeds = append(feeds, "ws://"+ln.Addr().String()+"/")
		}
		log.Printf("sim feed: %d symbols, %d msg/s x %d conns", *simSyms, *simRate, *simConns)
	}

	syms := symbols.NewSymbols()
	hub := alerts.NewHub()
	eng := engine.New(*shards, hub.Publish)
	eng.Start()

	clients := make([]*feed.Client, 0, len(feeds))
	for _, u := range feeds {
		c := feed.NewClient(feed.Config{URL: u, Subscribe: subs, Heartbeat: *heartbeat, Every: *hbEvery}, eng, syms)
		clients = append(clients, c)
		go c.Run(ctx)
	}

	srv := api.New(eng, hub, syms, clients)
	go srv.SampleRates(ctx)
	httpSrv := &http.Server{Addr: *addr, Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("listening on %s", *addr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http: %v", err)
		}
	}()

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	_ = pprofSrv.Shutdown(shutdownCtx)
	eng.Stop()
}
