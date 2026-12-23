package sw

import (
	"bytes"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prajyotdev530/stepwell/gen/stepwell/v1/stepwellv1connect"
)

// NewClient returns a client for one or more servers, given as URLs. If a server can't be
// reached the call moves to the next; every Stepwell call is safe to repeat.
func NewClient(token string, servers ...string) stepwellv1connect.StepwellServiceClient {
	hosts := make([]string, len(servers))
	for i, s := range servers {
		hosts[i] = strings.TrimSuffix(strings.TrimPrefix(s, "http://"), "/")
	}
	f := &failover{token: token, hosts: hosts, base: &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		ResponseHeaderTimeout: 5 * time.Second,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       30 * time.Second,
	}}
	f.current.Store(rand.Uint32N(1 << 16)) //nolint:gosec // spreads clients over servers
	return stepwellv1connect.NewStepwellServiceClient(&http.Client{Transport: f, Timeout: 15 * time.Second}, "http://stepwell")
}

type failover struct {
	token   string
	hosts   []string
	base    http.RoundTripper
	current atomic.Uint32
}

func (f *failover) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err = errors.Join(err, req.Body.Close()); err != nil {
		return nil, err
	}
	err = errors.New("no servers configured")
	for range f.hosts {
		n := f.current.Load()
		try := req.Clone(req.Context())
		try.URL.Host = f.hosts[int(n)%len(f.hosts)]
		try.Host = try.URL.Host
		try.Body = io.NopCloser(bytes.NewReader(body))
		try.ContentLength = int64(len(body))
		try.Header.Set("Authorization", "Bearer "+f.token)
		var res *http.Response
		if res, err = f.base.RoundTrip(try); err == nil {
			return res, nil
		}
		f.current.CompareAndSwap(n, n+1)
		if req.Context().Err() != nil {
			break
		}
	}
	return nil, err
}
