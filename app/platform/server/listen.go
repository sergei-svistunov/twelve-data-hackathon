package server

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"golang.org/x/crypto/acme/autocert"
)

// Listen says where the API is served. With TLSHost set it serves HTTPS on Addr
// with a Let's Encrypt certificate for that host, kept in TLSDir so restarts
// do not request a new one, and plain HTTP on HTTPAddr only for ACME
// challenges and redirects to HTTPS.
type Listen struct {
	Addr     string
	TLSHost  string
	TLSDir   string
	HTTPAddr string
}

// Run serves h until ctx is done, then shuts the servers down gracefully.
func Run(ctx context.Context, log *slog.Logger, h http.Handler, l Listen) error {
	main := &http.Server{Addr: l.Addr, Handler: h, ReadHeaderTimeout: 5 * time.Second}
	servers := []*http.Server{main}
	errc := make(chan error, 2)
	if l.TLSHost == "" {
		go func() { errc <- main.ListenAndServe() }()
		log.Info("listening", "addr", l.Addr)
	} else {
		m := &autocert.Manager{
			Prompt:     autocert.AcceptTOS,
			HostPolicy: autocert.HostWhitelist(l.TLSHost),
			Cache:      autocert.DirCache(l.TLSDir),
		}
		main.TLSConfig = m.TLSConfig()
		main.TLSConfig.MinVersion = tls.VersionTLS12
		redirect := &http.Server{Addr: l.HTTPAddr, Handler: m.HTTPHandler(nil), ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, redirect)
		go func() { errc <- main.ListenAndServeTLS("", "") }()
		go func() { errc <- redirect.ListenAndServe() }()
		log.Info("listening", "https", l.Addr, "http", l.HTTPAddr, "host", l.TLSHost, "certs", l.TLSDir)
	}
	var err error
	select {
	case err = <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range servers {
		if e := s.Shutdown(shutdown); err == nil {
			err = e
		}
	}
	return err
}
