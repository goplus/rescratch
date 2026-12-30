// Package hplb limits the HTTP concurrency and payload bandwidth of an
// executor process.
package hplb

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
)

const (
	ClassScheduler Class = "scheduler"
	ClassScratch   Class = "scratch"
	ClassArchive   Class = "archive"

	defaultClass = ClassScratch
	defaultChunk = 32 << 10
)

var (
	// ErrInvalidConfig indicates that a transport configuration cannot be used.
	ErrInvalidConfig = errors.New("hplb: invalid configuration")
	// ErrInvalidRequest indicates that RoundTrip received a nil or incomplete request.
	ErrInvalidRequest = errors.New("hplb: invalid request")
)

// Class identifies a bounded group of HTTP requests.
type Class string

// Config controls the process-wide and per-request limits.
//
// A zero rate means unlimited. A zero class limit inherits the corresponding
// process-wide limit. Positive rates with a zero burst use one second of burst.
type Config struct {
	MaxInFlight       int
	GlobalRateBPS     int64
	GlobalBurstBytes  int64
	DefaultRateBPS    int64
	RequestBurstBytes int64
	Classes           map[Class]ClassConfig
}

// ClassConfig overrides the concurrency and aggregate bandwidth for a class.
// A zero field inherits the process-wide setting.
type ClassConfig struct {
	MaxInFlight int
	RateBPS     int64
	BurstBytes  int64
}

// ClassSnapshot describes the instantaneous state of one request class.
type ClassSnapshot struct {
	InFlight    int
	MaxInFlight int
	Queued      int
	RateBPS     int64
	BurstBytes  int64
}

// Snapshot describes the instantaneous state of a Transport. It is intended
// for local control and diagnostics. It is not an admission reservation.
type Snapshot struct {
	InFlight       int
	MaxInFlight    int
	Queued         int
	Busy           bool
	BytesPerSecond int64
	Classes        map[Class]ClassSnapshot
}

// Transport is an http.RoundTripper that shares admission and bandwidth
// limits across all requests sent through it.
type Transport struct {
	base       http.RoundTripper
	config     Config
	admission  *admission
	rates      *rateGroup
	classNames []Class
}

// ClassTransport assigns one HPLB class to every request sent through Base.
// It is useful when an SDK does not expose a request-context hook.
type ClassTransport struct {
	Base  http.RoundTripper
	Class Class
}

func (t ClassTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, ErrInvalidRequest
	}
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(WithClass(req, t.Class))
}

// NewTransport wraps base with the configured process-level limits. A nil
// base uses http.DefaultTransport.
func NewTransport(base http.RoundTripper, cfg Config) (*Transport, error) {
	if cfg.MaxInFlight <= 0 || cfg.GlobalRateBPS < 0 || cfg.GlobalBurstBytes < 0 || cfg.DefaultRateBPS < 0 || cfg.RequestBurstBytes < 0 {
		return nil, ErrInvalidConfig
	}

	classes := make(map[Class]ClassConfig, len(cfg.Classes)+3)
	for _, class := range []Class{ClassScheduler, ClassScratch, ClassArchive} {
		classes[class] = ClassConfig{}
	}
	for class, classCfg := range cfg.Classes {
		if class == "" || classCfg.MaxInFlight < 0 || classCfg.RateBPS < 0 || classCfg.BurstBytes < 0 {
			return nil, ErrInvalidConfig
		}
		classes[class] = classCfg
	}

	effective := cfg
	effective.Classes = make(map[Class]ClassConfig, len(classes))
	for class, classCfg := range classes {
		if classCfg.MaxInFlight == 0 {
			classCfg.MaxInFlight = cfg.MaxInFlight
		}
		if classCfg.MaxInFlight > cfg.MaxInFlight {
			classCfg.MaxInFlight = cfg.MaxInFlight
		}
		if classCfg.RateBPS > 0 && classCfg.BurstBytes == 0 {
			classCfg.BurstBytes = defaultBurst(classCfg.RateBPS)
		}
		effective.Classes[class] = classCfg
	}
	if effective.GlobalRateBPS > 0 && effective.GlobalBurstBytes == 0 {
		effective.GlobalBurstBytes = defaultBurst(effective.GlobalRateBPS)
	}
	if effective.DefaultRateBPS > 0 && effective.RequestBurstBytes == 0 {
		effective.RequestBurstBytes = defaultBurst(effective.DefaultRateBPS)
	}
	if base == nil {
		base = http.DefaultTransport
	}
	classNames := make([]Class, 0, len(effective.Classes))
	for class := range effective.Classes {
		classNames = append(classNames, class)
	}
	return &Transport{
		base:       base,
		config:     effective,
		admission:  newAdmission(effective.MaxInFlight, effective.Classes),
		rates:      newRateGroup(effective),
		classNames: classNames,
	}, nil
}

// WithClass returns a request carrying its HPLB class. Empty classes use the
// default scratch class.
func WithClass(req *http.Request, class Class) *http.Request {
	if req == nil {
		return nil
	}
	if class == "" {
		class = defaultClass
	}
	return req.WithContext(context.WithValue(req.Context(), classKey{}, class))
}

// ClassOf returns the HPLB class carried by req.
func ClassOf(req *http.Request) Class {
	if req == nil {
		return defaultClass
	}
	if class, ok := req.Context().Value(classKey{}).(Class); ok && class != "" {
		return class
	}
	return defaultClass
}

// WaitPermit waits until a request of class can currently enter the
// concurrency gate. It is a preflight hint and does not reserve a permit.
// RoundTrip remains the authoritative admission operation.
func (t *Transport) WaitPermit(ctx context.Context, class Class) error {
	if t == nil || t.admission == nil {
		return ErrInvalidConfig
	}
	if ctx == nil {
		return ErrInvalidRequest
	}
	if class == "" {
		class = defaultClass
	}
	return t.admission.wait(ctx, class)
}

// Snapshot returns a copy of the current process and class state.
func (t *Transport) Snapshot() Snapshot {
	if t == nil || t.admission == nil {
		return Snapshot{}
	}
	global := t.admission.snapshot()
	classes := make(map[Class]ClassSnapshot, len(t.classNames))
	for _, class := range t.classNames {
		cfg := t.config.Classes[class]
		state := t.admission.classSnapshot(class)
		classes[class] = ClassSnapshot{
			InFlight:    state.inFlight,
			MaxInFlight: cfg.MaxInFlight,
			Queued:      state.queued,
			RateBPS:     cfg.RateBPS,
			BurstBytes:  cfg.BurstBytes,
		}
	}
	return Snapshot{
		InFlight:       global.inFlight,
		MaxInFlight:    t.config.MaxInFlight,
		Queued:         global.queued,
		Busy:           global.inFlight >= t.config.MaxInFlight || global.queued > 0,
		BytesPerSecond: t.config.GlobalRateBPS,
		Classes:        classes,
	}
}

// RoundTrip implements http.RoundTripper. It waits for an admission permit,
// limits request and response payload reads, and holds the permit until the
// response body reaches EOF or is closed.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t == nil || t.admission == nil {
		return nil, ErrInvalidConfig
	}
	if req == nil || req.URL == nil || req.Context() == nil {
		return nil, ErrInvalidRequest
	}
	class := ClassOf(req)
	if err := t.admission.acquire(req.Context(), class); err != nil {
		return nil, err
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { t.admission.release(class) })
	}
	requestRate := newBucket(t.config.DefaultRateBPS, t.config.RequestBurstBytes)
	request := req.Clone(req.Context())
	if request.Body != nil {
		request.Body = &rateBody{bodyState: bodyState{
			body:    request.Body,
			ctx:     request.Context(),
			rates:   t.rates,
			class:   class,
			request: requestRate,
			chunk:   t.chunkSize(class, requestRate),
		}}
		if request.GetBody != nil {
			getBody := request.GetBody
			request.GetBody = func() (io.ReadCloser, error) {
				body, err := getBody()
				if err != nil {
					return nil, err
				}
				return &rateBody{bodyState: bodyState{
					body:    body,
					ctx:     request.Context(),
					rates:   t.rates,
					class:   class,
					request: requestRate,
					chunk:   t.chunkSize(class, requestRate),
				}}, nil
			}
		}
	}
	response, err := t.base.RoundTrip(request)
	if err != nil {
		release()
		return nil, err
	}
	if response == nil {
		release()
		return nil, errors.New("hplb: round trip returned a nil response")
	}
	if response.Body == nil || response.Body == http.NoBody {
		release()
		return response, nil
	}
	response.Body = &responseBody{
		rateBody: rateBody{bodyState: bodyState{
			body:    response.Body,
			ctx:     request.Context(),
			rates:   t.rates,
			class:   class,
			request: requestRate,
			chunk:   t.chunkSize(class, requestRate),
		}},
		release: release,
	}
	return response, nil
}

func (t *Transport) chunkSize(class Class, request *bucket) int64 {
	chunk := int64(defaultChunk)
	for _, burst := range []int64{t.config.GlobalBurstBytes, t.config.Classes[class].BurstBytes, t.config.RequestBurstBytes} {
		if burst > 0 && burst < chunk {
			chunk = burst
		}
	}
	if request != nil && request.burst > 0 && int64(request.burst) < chunk {
		chunk = int64(request.burst)
	}
	if chunk < 1 {
		return 1
	}
	return chunk
}

type classKey struct{}

type bodyState struct {
	body    io.ReadCloser
	ctx     context.Context
	rates   *rateGroup
	class   Class
	request *bucket
	chunk   int64
}

type rateBody struct {
	bodyState
}

func (b *rateBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.chunk > 0 && int64(len(p)) > b.chunk {
		p = p[:b.chunk]
	}
	n, err := b.body.Read(p)
	if n > 0 {
		if waitErr := b.rates.wait(b.ctx, b.class, b.request, int64(n)); waitErr != nil {
			if err == nil {
				err = waitErr
			}
		}
	}
	return n, err
}

func (b *rateBody) Close() error { return b.body.Close() }

type responseBody struct {
	rateBody
	release func()
	once    sync.Once
}

func (b *responseBody) Read(p []byte) (int, error) {
	n, err := b.rateBody.Read(p)
	if err != nil {
		b.once.Do(b.release)
	}
	return n, err
}

func (b *responseBody) Close() error {
	err := b.rateBody.Close()
	b.once.Do(b.release)
	return err
}

func defaultBurst(rate int64) int64 {
	if rate <= 0 {
		return 0
	}
	return rate
}
