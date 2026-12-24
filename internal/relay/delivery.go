package relay

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Endpoint struct {
	URL        string
	Secret     string
	AllowLocal bool // only for operator-controlled integration fixtures
}

func Signature(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func Verify(secret, signature string, payload []byte) bool {
	return hmac.Equal([]byte(signature), []byte(Signature(secret, payload)))
}

func publicAddress(ip net.IP) bool {
	return ip.IsGlobalUnicast() && !ip.IsPrivate() && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() &&
		!ip.IsLinkLocalMulticast() && !ip.IsUnspecified() && !ip.IsMulticast()
}

func endpointClient(endpoint Endpoint) *http.Client {
	dialer := net.Dialer{Timeout: 3 * time.Second}
	return &http.Client{
		Timeout:       8 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				if endpoint.AllowLocal {
					return dialer.DialContext(ctx, network, address)
				}
				host, port, err := net.SplitHostPort(address)
				if err != nil {
					return nil, err
				}
				ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
				if err != nil {
					return nil, err
				}
				_, shared, _ := net.ParseCIDR("100.64.0.0/10")
				for _, ip := range ips {
					if !publicAddress(ip.IP) || shared.Contains(ip.IP) {
						return nil, errors.New("destination resolves to a non-public address")
					}
				}
				if len(ips) == 0 {
					return nil, errors.New("destination resolved to no addresses")
				}
				var last error
				for _, ip := range ips {
					conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.IP.String(), port))
					if err == nil {
						return conn, nil
					}
					last = err
				}
				return nil, last
			},
		},
	}
}

func Deliver(ctx context.Context, e Event, endpoint Endpoint) Attempt {
	a := Attempt{Status: "retryable", Number: e.Attempts}
	start := time.Now()
	parsed, err := url.Parse(endpoint.URL)
	if err != nil || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "https" && !(endpoint.AllowLocal && parsed.Scheme == "http")) {
		a.Status = "failed"
		a.Error = "destination must use HTTPS"
		return a
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.URL, strings.NewReader(e.Payload))
	if err != nil {
		a.Status = "failed"
		a.Error = err.Error()
		return a
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-TraceRelay-Event", fmt.Sprintf("%s/%s", e.Source, e.EventID))
	req.Header.Set("X-TraceRelay-Attempt", fmt.Sprint(e.Attempts))
	req.Header.Set("X-TraceRelay-Timestamp", strconv.FormatInt(start.UTC().Unix(), 10))
	req.Header.Set("X-TraceRelay-Signature", Signature(endpoint.Secret, []byte(e.Payload)))
	var mu sync.Mutex
	var dnsStart, tcpStart, tlsStart time.Time
	var dnsDuration, tcpDuration, tlsDuration int64
	trace := &httptrace.ClientTrace{
		DNSStart: func(httptrace.DNSStartInfo) { mu.Lock(); dnsStart = time.Now(); mu.Unlock() },
		DNSDone: func(httptrace.DNSDoneInfo) {
			mu.Lock()
			if !dnsStart.IsZero() {
				dnsDuration = time.Since(dnsStart).Milliseconds()
			}
			mu.Unlock()
		},
		ConnectStart: func(string, string) { mu.Lock(); tcpStart = time.Now(); mu.Unlock() },
		ConnectDone: func(string, string, error) {
			mu.Lock()
			if !tcpStart.IsZero() {
				tcpDuration = time.Since(tcpStart).Milliseconds()
			}
			mu.Unlock()
		},
		TLSHandshakeStart: func() { mu.Lock(); tlsStart = time.Now(); mu.Unlock() },
		TLSHandshakeDone: func(tls.ConnectionState, error) {
			mu.Lock()
			if !tlsStart.IsZero() {
				tlsDuration = time.Since(tlsStart).Milliseconds()
			}
			mu.Unlock()
		},
	}
	resp, err := endpointClient(endpoint).Do(req.WithContext(httptrace.WithClientTrace(ctx, trace)))
	mu.Lock()
	a.DNS, a.TCP, a.TLS = dnsDuration, tcpDuration, tlsDuration
	mu.Unlock()
	if err != nil {
		a.Error = err.Error()
	} else {
		a.HTTPCode = resp.StatusCode
		n, _ := io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		a.Bytes = n
		switch {
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			a.Status = "delivered"
		case resp.StatusCode == 408 || resp.StatusCode == 429 || resp.StatusCode >= 500:
			a.Error = http.StatusText(resp.StatusCode)
			a.retryAfter = retryAfter(resp.Header.Get("Retry-After"), time.Now())
		default:
			a.Status = "failed"
			a.Error = http.StatusText(resp.StatusCode)
		}
	}
	a.Duration = time.Since(start).Milliseconds()
	return a
}

const maxBackoff = 60 * time.Second

func Backoff(attempt int) time.Duration {
	delay := 2 * time.Second
	for i := 1; i < attempt && delay < maxBackoff; i++ {
		delay *= 2
	}
	return min(delay, maxBackoff)
}

const maxRetryAfter = 15 * time.Minute

func retryAfter(value string, now time.Time) time.Duration {
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		return time.Duration(min(seconds, uint64(maxRetryAfter/time.Second))) * time.Second
	}
	when, err := http.ParseTime(value)
	if err != nil {
		return 0
	}
	return min(max(0, when.Sub(now)), maxRetryAfter)
}

func retryDelay(attempt int, receiverDelay time.Duration) time.Duration {
	base := Backoff(attempt)
	jitter := rand.N(base / 4)
	return max(min(base+jitter, maxBackoff), receiverDelay)
}

func Work(ctx context.Context, store Store, endpoints map[string]Endpoint) {
	for ctx.Err() == nil {
		e, ok, err := store.Claim(ctx, time.Now().UTC(), 30*time.Second)
		if err != nil {
			slog.Error("claim", "error", err)
		}
		if !ok || err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(400 * time.Millisecond):
				continue
			}
		}
		endpoint, ok := endpoints[e.Destination]
		attempt := Attempt{Status: "failed", Error: "destination is no longer configured"}
		if ok {
			attempt = Deliver(ctx, e, endpoint)
		}
		// Use a bounded independent context to record a completed attempt during graceful shutdown.
		finishCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = store.Finish(finishCtx, e, attempt, time.Now().UTC(), retryDelay(e.Attempts, attempt.retryAfter))
		cancel()
		if err != nil {
			slog.Error("complete delivery", "event", e.ID, "error", err)
		}
	}
}
