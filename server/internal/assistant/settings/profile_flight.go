package settings

import (
	"bytes"
	"context"
	"net/http"
	"sync"

	"github.com/nwverse/persona/server/internal/assistantwire"
)

// ProfileFlightKey identifies an in-flight GET /api/v1/assistant response build.
type profileFlightKey struct {
	space         string
	archived      bool
	topics        string
	tag           string
	fullRole      bool
	pinsSupported bool
	lang          string
	plain         bool
}

type capturedProfileResponse struct {
	status int
	header http.Header
	body   []byte
}

type profileFlightCall struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	resp    capturedProfileResponse
}

// ProfileFlight coalesces concurrent identical GET /api/v1/assistant (and ?space=...) builds
// in flight without retaining responses after completion. Invalidate detaches all active flights
// so any read arriving after a write executes fresh.
type ProfileFlight struct {
	mu      sync.Mutex
	entries map[profileFlightKey]*profileFlightCall
}

// Invalidate detaches active profile flights so reads after a write never join pre-write builds.
func (f *ProfileFlight) Invalidate() {
	if f == nil {
		return
	}
	f.mu.Lock()
	clear(f.entries)
	f.mu.Unlock()
}

// Serve coalesces concurrent identical GET /api/v1/assistant builds and replays the immutable
// response to each waiting caller, applying per-request If-None-Match 304 handling.
func (f *ProfileFlight) Serve(
	w http.ResponseWriter,
	r *http.Request,
	space string,
	archived bool,
	topics string,
	tag string,
	fullRole bool,
	pinsSupported bool,
	lang string,
	build func(http.ResponseWriter, *http.Request),
) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	if f == nil {
		build(w, r)
		return
	}
	key := profileFlightKey{
		space:         space,
		archived:      archived,
		topics:        topics,
		tag:           tag,
		fullRole:      fullRole,
		pinsSupported: pinsSupported,
		lang:          lang,
		plain:         plainProfileGET(r),
	}

	f.mu.Lock()
	call := f.entries[key]
	if call == nil {
		flightCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		call = &profileFlightCall{
			done:    make(chan struct{}),
			cancel:  cancel,
			waiters: 1,
		}
		if f.entries == nil {
			f.entries = make(map[profileFlightKey]*profileFlightCall)
		}
		f.entries[key] = call
		f.mu.Unlock()

		// Strip caller-specific conditional headers so the shared build captures the full 200 body + ETag.
		sharedReq := r.Clone(flightCtx)
		sharedReq.Header.Del("If-None-Match")
		go f.run(key, call, sharedReq, build)
	} else {
		call.waiters++
		f.mu.Unlock()
	}

	select {
	case <-call.done:
		replayProfileResponse(w, r, call.resp)
	case <-ctx.Done():
		f.mu.Lock()
		call.waiters--
		if call.waiters == 0 {
			if f.entries[key] == call {
				delete(f.entries, key)
			}
			call.cancel()
		}
		f.mu.Unlock()
	}
}

func (f *ProfileFlight) run(key profileFlightKey, call *profileFlightCall, req *http.Request, build func(http.ResponseWriter, *http.Request)) {
	defer func() {
		f.mu.Lock()
		if f.entries[key] == call {
			delete(f.entries, key)
		}
		f.mu.Unlock()
		call.cancel()
		close(call.done)
	}()
	rec := &profileCaptureWriter{header: make(http.Header)}
	build(rec, req)
	status := rec.status
	if status == 0 {
		status = http.StatusOK
	}
	call.resp = capturedProfileResponse{
		status: status,
		header: rec.header,
		body:   rec.body.Bytes(),
	}
}

func replayProfileResponse(w http.ResponseWriter, r *http.Request, resp capturedProfileResponse) {
	dst := w.Header()
	for k, vals := range resp.header {
		dst[k] = append([]string(nil), vals...)
	}
	if resp.status == http.StatusOK {
		if tag := resp.header.Get("ETag"); tag != "" && assistantwire.WeakETagMatches(r.Header.Values("If-None-Match"), tag) {
			dst.Del("Content-Length")
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	w.WriteHeader(resp.status)
	_, _ = w.Write(resp.body)
}

type profileCaptureWriter struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (c *profileCaptureWriter) Header() http.Header         { return c.header }
func (c *profileCaptureWriter) WriteHeader(status int)      { c.status = status }
func (c *profileCaptureWriter) Write(p []byte) (int, error) { return c.body.Write(p) }
