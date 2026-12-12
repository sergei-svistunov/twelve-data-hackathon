package feed

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gobwas/ws"

	"events/internal/engine"
	"events/internal/symbols"
)

type Config struct {
	URL       string
	Subscribe []string      // text messages sent after connect
	Heartbeat string        // text message sent every HeartbeatEvery; empty disables
	Every     time.Duration // heartbeat interval
}

type Stats struct {
	Msgs     atomic.Uint64
	Bytes    atomic.Uint64
	Bad      atomic.Uint64
	Connects atomic.Uint64
}

type Client struct {
	cfg   Config
	eng   *engine.Engine
	syms  *symbols.Registry
	Stats Stats
}

func NewClient(cfg Config, eng *engine.Engine, syms *symbols.Registry) *Client {
	return &Client{cfg: cfg, eng: eng, syms: syms}
}

// Run connects and reconnects with backoff until ctx is done.
func (c *Client) Run(ctx context.Context) {
	in := c.eng.NewIngester()
	cache := c.syms.NewCache()
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		start := time.Now()
		err := c.session(ctx, in, cache)
		if ctx.Err() != nil {
			return
		}
		log.Printf("feed %s: %v", c.cfg.URL, err)
		if time.Since(start) > 10*time.Second {
			backoff = 100 * time.Millisecond
		}
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

type wsConn struct {
	mu   sync.Mutex
	conn net.Conn
}

func (w *wsConn) write(op ws.OpCode, p []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return ws.WriteFrame(w.conn, ws.MaskFrame(ws.NewFrame(op, true, p)))
}

func (c *Client) session(ctx context.Context, in *engine.Ingester, cache *symbols.Cache) error {
	d := ws.Dialer{Timeout: 10 * time.Second}
	conn, br, _, err := d.Dial(ctx, c.cfg.URL)
	if err != nil {
		return err
	}
	defer conn.Close()
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetReadBuffer(8 << 20)
	}
	c.Stats.Connects.Add(1)
	log.Printf("feed connected: %s", c.cfg.URL)

	var src io.Reader = conn
	if br != nil && br.Buffered() > 0 {
		src = io.MultiReader(br, conn)
	}
	rd := bufio.NewReaderSize(src, 1<<20)
	w := &wsConn{conn: conn}

	for _, m := range c.cfg.Subscribe {
		if err := w.write(ws.OpText, []byte(m)); err != nil {
			return err
		}
	}

	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		<-sctx.Done()
		_ = conn.SetReadDeadline(time.Unix(1, 0))
	}()
	if c.cfg.Heartbeat != "" && c.cfg.Every > 0 {
		go func() {
			t := time.NewTicker(c.cfg.Every)
			defer t.Stop()
			for {
				select {
				case <-t.C:
					if w.write(ws.OpText, []byte(c.cfg.Heartbeat)) != nil {
						return
					}
				case <-sctx.Done():
					return
				}
			}
		}()
	}

	var (
		frame []byte
		msg   []byte
		p     Price
	)
	defer in.Flush()
	for {
		op, fin, payload, err := readFrame(rd, frame)
		if err != nil {
			return err
		}
		frame = payload[:0]
		switch op {
		case byte(ws.OpPing):
			if err := w.write(ws.OpPong, payload); err != nil {
				return err
			}
			continue
		case byte(ws.OpPong):
			continue
		case byte(ws.OpClose):
			return errors.New("server closed")
		}
		data := payload
		if op == byte(ws.OpContinuation) || !fin {
			msg = append(msg, payload...)
			if !fin {
				continue
			}
			data = msg
		}
		c.Stats.Msgs.Add(1)
		c.Stats.Bytes.Add(uint64(len(data)))
		now := time.Now().UnixNano()
		for off := 0; ; {
			obj, next := nextObject(data, off)
			if obj == nil {
				break
			}
			off = next
			if !ParsePrice(obj, &p) {
				c.Stats.Bad.Add(1)
				continue
			}
			in.Push(engine.Tick{Sym: cache.ID(p.Sym), Price: p.Price, TS: p.TS, Recv: now})
		}
		msg = msg[:0]
		if rd.Buffered() == 0 {
			in.Flush()
		}
	}
}

// readFrame reads one frame into buf (reused) and returns the unmasked payload.
func readFrame(rd *bufio.Reader, buf []byte) (op byte, fin bool, payload []byte, err error) {
	h, err := rd.Peek(2)
	if err != nil {
		return 0, false, nil, err
	}
	b0, b1 := h[0], h[1]
	hl := 2
	n := uint64(b1 & 0x7f)
	switch n {
	case 126:
		hl += 2
	case 127:
		hl += 8
	}
	masked := b1&0x80 != 0
	if masked {
		hl += 4
	}
	h, err = rd.Peek(hl)
	if err != nil {
		return 0, false, nil, err
	}
	switch n {
	case 126:
		n = uint64(binary.BigEndian.Uint16(h[2:]))
	case 127:
		n = binary.BigEndian.Uint64(h[2:])
	}
	if n > 64<<20 {
		return 0, false, nil, fmt.Errorf("frame too large: %d", n)
	}
	var mask [4]byte
	if masked {
		copy(mask[:], h[hl-4:])
	}
	_, _ = rd.Discard(hl)
	if uint64(cap(buf)) < n {
		buf = make([]byte, n, max(n, 4096))
	}
	buf = buf[:n]
	if _, err = io.ReadFull(rd, buf); err != nil {
		return 0, false, nil, err
	}
	if masked {
		ws.Cipher(buf, mask, 0)
	}
	return b0 & 0x0f, b0&0x80 != 0, buf, nil
}

// nextObject returns the next top-level JSON object in data at or after off
// (handles a single object, an array of objects, or newline-delimited objects).
func nextObject(data []byte, off int) (obj []byte, next int) {
	depth, start := 0, -1
	inStr, esc := false, false
	for i := off; i < len(data); i++ {
		c := data[i]
		if inStr {
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			if depth == 0 {
				start = i
			}
			depth++
		case '}':
			depth--
			if depth == 0 && start >= 0 {
				return data[start : i+1], i + 1
			}
		}
	}
	return nil, len(data)
}
