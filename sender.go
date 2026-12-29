package dataplot

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// The first retry comes after about a second. Each one after it waits twice as long.
	firstDelay   = time.Second
	longestDelay = time.Minute
	// The longest Retry-After we honour, so a bad header cannot stop sending for good.
	longestRetryAfter = 10 * time.Minute
	// How long to wait after a 402, unless the server says.
	pause = 5 * time.Minute
	// Enough for the reasons why events were rejected.
	answerBytes = 1024 * 1024
)

// waiting is an event that has not been sent.
type waiting struct {
	id   uint64
	name string
	body []byte
}

// sender holds events and gets them to the ingestion service: batches, retries and pauses.
type sender struct {
	http *http.Client
	// Sends run one after another, so a batch is never sent twice at once.
	sending sync.Mutex

	mu      sync.Mutex
	options Options
	queue   []waiting
	lastID  uint64
	// Set while there is something to send later.
	timer      *time.Timer
	isRetrying bool
	// Failed attempts in a row.
	failures int
	// The key is wrong, so nothing is sent until configure gives another.
	isRefused   bool
	pausedUntil time.Time
	isClosed    bool
}

func newSender() *sender {
	return &sender{
		http: &http.Client{
			// The key goes to the host it was meant for, and nowhere else.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		options: Options{
			FlushAt: 20, FlushInterval: 5 * time.Second, MaxQueueSize: 1000, Timeout: 10 * time.Second,
		},
	}
}

func (s *sender) configure(options Options) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key := strings.TrimSpace(options.APIKey); key != "" && key != s.options.APIKey {
		s.options.APIKey = key
		s.isRefused = false
	}
	if options.Host != "" {
		s.options.Host = strings.TrimRight(options.Host, "/")
	}
	if options.FlushAt > 0 {
		s.options.FlushAt = min(options.FlushAt, batchEvents)
	}
	if options.FlushInterval > 0 {
		s.options.FlushInterval = options.FlushInterval
	}
	if options.MaxQueueSize > 0 {
		s.options.MaxQueueSize = options.MaxQueueSize
	}
	if options.Timeout > 0 {
		s.options.Timeout = options.Timeout
	}
	if options.Logger != nil {
		s.options.Logger = options.Logger
	}
	s.options.Debug = s.options.Debug || options.Debug
	if len(s.queue) > 0 {
		s.wakeIn(s.options.FlushInterval)
	}
}

func (s *sender) setDebug(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.options.Debug = on
}

func (s *sender) config() Options {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.options
}

func (s *sender) isReady() bool {
	options := s.config()
	return options.APIKey != "" && options.Host != ""
}

// log must not be called with the lock.
func (s *sender) log(format string, args ...any) {
	if s.config().Debug {
		s.warn(format, args...)
	}
}

func (s *sender) warn(format string, args ...any) {
	logger := s.config().Logger
	if logger == nil {
		logger = log.Default()
	}
	logger.Printf("[dataplot] "+format, args...)
}

// The queue

func (s *sender) add(event waiting) {
	s.mu.Lock()
	if s.isClosed {
		s.mu.Unlock()
		s.log("dropped %s: the client was shut down", event.name)
		return
	}
	s.lastID++
	event.id = s.lastID
	s.queue = append(s.queue, event)
	overflow := len(s.queue) - s.options.MaxQueueSize
	if overflow > 0 {
		s.queue = slices.Delete(s.queue, 0, overflow)
	}
	if len(s.queue) >= s.options.FlushAt && !s.isRetrying {
		s.wakeIn(0)
	} else if s.timer == nil {
		s.wakeIn(s.options.FlushInterval)
	}
	s.mu.Unlock()
	s.log("queued %s", event.name)
	if overflow > 0 {
		s.log("dropped the %d oldest unsent events: the queue is full", overflow)
	}
}

// wakeIn sends after this long. It needs the lock.
func (s *sender) wakeIn(delay time.Duration) {
	s.stopTimer()
	if !s.isClosed {
		s.timer = time.AfterFunc(delay, s.flush)
	}
}

func (s *sender) stopTimer() {
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

// nextBatch is the oldest events that fit in one request, or none if nothing may be sent now.
func (s *sender) nextBatch() []waiting {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.canSend() {
		return nil
	}
	size := overheadBytes
	for index, event := range s.queue {
		size += len(event.body) + overheadBytes
		if index == batchEvents || index > 0 && size > bodyBytes {
			return slices.Clone(s.queue[:index])
		}
	}
	return slices.Clone(s.queue)
}

// remove takes a batch out of the queue. The oldest may be gone already, if it was full.
func (s *sender) remove(batch []waiting) {
	s.mu.Lock()
	defer s.mu.Unlock()
	first, last := batch[0].id, batch[len(batch)-1].id
	s.queue = slices.DeleteFunc(s.queue, func(event waiting) bool {
		return event.id >= first && event.id <= last
	})
}

// Sending

// flush sends every waiting event now.
func (s *sender) flush() {
	s.sending.Lock()
	defer s.sending.Unlock()
	s.mu.Lock()
	s.stopTimer()
	s.isRetrying = false
	s.mu.Unlock()
	for {
		batch := s.nextBatch()
		if len(batch) == 0 {
			break
		}
		delay, isRetry := s.deliver(batch)
		s.mu.Lock()
		if isRetry {
			s.isRetrying = true
			s.wakeIn(delay)
			s.mu.Unlock()
			s.log("next attempt in %v", delay)
			return
		}
		s.failures = 0
		s.mu.Unlock()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Flushing early does not end a pause: wake up when it does.
	if left := time.Until(s.pausedUntil); left > 0 && len(s.queue) > 0 {
		s.isRetrying = true
		s.wakeIn(left)
	}
}

func (s *sender) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.isClosed = true
	s.stopTimer()
}

// canSend needs the lock.
func (s *sender) canSend() bool {
	return s.options.APIKey != "" && s.options.Host != "" && !s.isRefused &&
		!time.Now().Before(s.pausedUntil)
}

// deliver sends one batch, and removes from the queue whatever must not be sent again. It says how
// long to wait if the batch has to be tried again.
func (s *sender) deliver(batch []waiting) (delay time.Duration, isRetry bool) {
	status, header, answer, err := s.post(batch)
	if err != nil {
		s.log("could not reach the server, will retry: %v", err)
		return s.backoff(), true
	}
	switch {
	case status >= 200 && status < 300:
		s.remove(batch)
		s.logSent(batch, answer)
	case status == http.StatusUnauthorized:
		s.mu.Lock()
		s.isRefused = true
		s.mu.Unlock()
		s.warn("the API key was refused (401): stopped sending")
	case status == http.StatusPaymentRequired:
		s.remove(batch)
		wait, ok := retryAfter(header)
		if !ok {
			wait = pause
		}
		s.mu.Lock()
		s.pausedUntil = time.Now().Add(wait)
		s.mu.Unlock()
		s.log("dropped %d events: the allowance is used up (402), pausing", len(batch))
	case status == http.StatusRequestEntityTooLarge && len(batch) > 1:
		s.log("batch too large (413): splitting %d events in two", len(batch))
		middle := (len(batch) + 1) / 2
		if delay, isRetry = s.deliver(batch[:middle]); isRetry {
			return delay, true
		}
		s.mu.Lock()
		canSend := s.canSend()
		s.mu.Unlock()
		if canSend {
			return s.deliver(batch[middle:])
		}
	case status == http.StatusRequestTimeout, status == http.StatusTooManyRequests, status >= 500:
		s.log("the server answered %d, will retry", status)
		if wait, ok := retryAfter(header); ok && status == http.StatusTooManyRequests {
			return wait, true
		}
		return s.backoff(), true
	default:
		// Sending the same request again cannot help.
		s.remove(batch)
		s.log("dropped %d events: the server answered %d %s", len(batch), status, answer)
	}
	return 0, false
}

func (s *sender) backoff() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	ceiling := min(longestDelay, firstDelay<<min(s.failures, 10))
	s.failures++
	// Half of it is random, so many servers do not retry at the same moment.
	return ceiling/2 + rand.N(ceiling/2)
}

func (s *sender) post(batch []waiting) (int, http.Header, []byte, error) {
	options := s.config()
	// So the server can correct the clock of this machine.
	sentAt := `,"sent_at":"` + now() + `"}`
	var body bytes.Buffer
	body.WriteString(`{"events":[`)
	for index, event := range batch {
		if index > 0 {
			body.WriteByte(',')
		}
		body.Write(event.body[:len(event.body)-1])
		body.WriteString(sentAt)
	}
	body.WriteString(`]}`)

	ctx, cancel := context.WithTimeout(context.Background(), options.Timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, options.Host+"/v1/events", &body)
	if err != nil {
		return 0, nil, nil, err
	}
	request.Header.Set("Authorization", "Bearer "+options.APIKey)
	request.Header.Set("Content-Type", "application/json")
	response, err := s.http.Do(request)
	if err != nil {
		return 0, nil, nil, err
	}
	defer response.Body.Close()
	// The status is what counts. Without all of the answer there is only less to log.
	answer, _ := io.ReadAll(io.LimitReader(response.Body, answerBytes))
	return response.StatusCode, response.Header, answer, nil
}

// logSent says why events were rejected: the server may accept a batch and still do that.
func (s *sender) logSent(batch []waiting, answer []byte) {
	if !s.config().Debug {
		return
	}
	s.log("sent %d events", len(batch))
	var result struct {
		Rejected []struct {
			Index         int
			Code, Message string
		}
	}
	if err := json.Unmarshal(answer, &result); err != nil {
		return
	}
	for _, rejection := range result.Rejected {
		if rejection.Index >= 0 && rejection.Index < len(batch) {
			s.log("rejected %s: %s, %s", batch[rejection.Index].name, rejection.Code, rejection.Message)
		}
	}
}

// retryAfter is what a Retry-After header asks for. It holds seconds or a date.
func retryAfter(header http.Header) (time.Duration, bool) {
	value := header.Get("Retry-After")
	if seconds, err := strconv.Atoi(value); err == nil {
		seconds = min(max(seconds, 0), int(longestRetryAfter/time.Second))
		return time.Duration(seconds) * time.Second, true
	}
	if date, err := http.ParseTime(value); err == nil {
		return min(max(time.Until(date), 0), longestRetryAfter), true
	}
	return 0, false
}
