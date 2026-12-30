package vexo

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	maxBackoff    = 30 * time.Second
	maxRetryAfter = 60 * time.Second

	// The hint in the OnError messages for a redirect, a 2xx that isn't the API's, and a port past 65535, the same in
	// every Vexo SDK.
	checkHost = "check the host setting"
)

// Error reports messages the client could not deliver. OnError receives it.
type Error struct {
	// Status is the HTTP status of a rejected batch or of a 2xx that isn't the API's answer, or 0.
	Status int
	// Batch holds the JSON of the messages that weren't delivered: a batch that failed (including
	// one whose 2xx response broke off or isn't the API's answer, which the API may have stored) or
	// was rejected, failed messages whose resend the shutdown deadline stopped, or what was still
	// queued at the shutdown deadline.
	Batch []json.RawMessage
	// Dropped lists the messages the API dropped, or still reported as failed after the last
	// retry, each with the API's reason.
	Dropped []DroppedMessage
	// Err is the underlying error, such as a network error, or nil.
	Err error

	msg string
}

func (e *Error) Error() string { return e.msg }

func (e *Error) Unwrap() error { return e.Err }

// DroppedMessage is a message the API didn't store.
type DroppedMessage struct {
	// Message is the message's JSON.
	Message json.RawMessage
	// Reason is the API's reason, such as "event is required".
	Reason string
}

// One entry of the dropped or failed list of an API response; Index is the message's position in the request.
type messageResult struct {
	Index  int    `json:"index"`
	Reason string `json:"reason"`
}

// drain sends everything queued, a batch at a time. Once the shutdown deadline has passed, it
// reports what is left instead.
func (c *Client) drain() {
	for {
		if c.ctx.Err() != nil {
			c.dropQueue()
			return
		}
		batch := c.nextBatch()
		if len(batch) == 0 {
			return
		}
		if err := c.send(batch); err != nil {
			c.onError(err)
		}
	}
}

// nextBatch takes up to FlushAt messages that fit in one request body.
func (c *Client) nextBatch() []json.RawMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	size, n := len(batchEnvelope), 0
	// n is also the number of commas between the messages taken so far.
	for n < len(c.queue) && n < c.flushAt && size+len(c.queue[n])+n <= maxBodyBytes {
		size += len(c.queue[n])
		n++
	}
	batch := c.queue[:n:n]
	c.queue = c.queue[n:]
	return batch
}

func (c *Client) dropQueue() {
	c.mu.Lock()
	dropped := c.queue
	c.queue = nil
	c.mu.Unlock()
	if len(dropped) > 0 {
		c.onError(&Error{msg: fmt.Sprintf("vexo: shutdown deadline reached; %d message(s) dropped", len(dropped)), Batch: dropped})
	}
}

// send posts one batch to /v1/batch. Network errors, 429, and 5xx are retried with exponential
// backoff (or the API's Retry-After); the messages the API reports as failed are sent again the
// same way. Dropped messages are reported, not retried.
func (c *Client) send(batch []json.RawMessage) *Error {
	// Past 65535, every request would fail as if the network were down (SPEC W3): report each batch at once.
	if c.badPort {
		return &Error{msg: "vexo: batch not sent: Host's port must be a number from 0 to 65535; " + checkHost, Batch: batch}
	}
	maxRetries := c.maxRetries
	if c.circuitOpen {
		maxRetries = 0
	}
	for attempt := 0; ; attempt++ {
		resp, body, err := c.post(batch)
		last := attempt >= maxRetries || c.ctx.Err() != nil
		wait := backoff(attempt)
		var failure *Error // what this attempt failed with, when it may be retried: a network error, 429, or 5xx
		switch {
		// A 2xx whose body breaks off counts as a network error: its lists of dropped and failed messages are
		// lost. The API stores a resent capture once (SPEC A18); a resent identify merges the same traits again.
		case resp == nil || err != nil && resp.StatusCode/100 == 2:
			msg := "vexo: batch not sent: "
			if resp != nil {
				msg = fmt.Sprintf("vexo: batch sent, but its HTTP %d response broke off: ", resp.StatusCode)
			}
			failure = &Error{msg: msg + err.Error(), Batch: batch, Err: err}
		case resp.StatusCode/100 == 2:
			// The API's every answer is a JSON object with a success key. Any other body (a proxy's or a web
			// server's page, say) came from something else, which may have passed the batch on: it's reported, not
			// retried, and the circuit is left as it is (SPEC C27). An empty body (a 204, say) counts as delivered.
			// A map, since a struct field would also match "Success" or "SUCCESS".
			var envelope map[string]json.RawMessage
			if len(body) > 0 && (json.Unmarshal(body, &envelope) != nil || envelope["success"] == nil) {
				return &Error{msg: fmt.Sprintf("vexo: batch sent, but the HTTP %d response isn't the Vexo API's; %s",
					resp.StatusCode, checkHost), Status: resp.StatusCode, Batch: batch}
			}
			c.circuitOpen = false
			var result struct {
				Dropped []messageResult `json:"dropped"`
				Failed  []messageResult `json:"failed"`
			}
			_ = json.Unmarshal(envelope["data"], &result) // a data that isn't an object: nothing dropped or failed
			c.report(batch, result.Dropped, "the server dropped")
			failed := pick(batch, result.Failed)
			if len(failed) == 0 {
				return nil
			}
			if last {
				c.report(batch, result.Failed, "the server could not store")
				return nil
			}
			batch = failed
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			failure = rejected(resp, body, err, batch)
			if d, ok := retryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
				wait = d
			}
		default:
			return rejected(resp, body, err, batch)
		}
		if failure != nil && last {
			c.circuitOpen = true
			return failure
		}
		c.sleep(wait)
		// The shutdown deadline ended the wait: report the failure before it (SPEC C17), or, before a resend of
		// failed messages, the deadline, not the canceled request that would follow.
		if c.ctx.Err() != nil {
			if failure != nil {
				return failure
			}
			return &Error{msg: "vexo: shutdown deadline reached before the batch was sent", Batch: batch}
		}
	}
}

// post sends one request and reads and closes the response body. Once the headers arrive, it
// returns the response, what was read of the body, and any error that cut the body off.
func (c *Client) post(batch []json.RawMessage) (*http.Response, []byte, error) {
	var payload bytes.Buffer
	payload.WriteString(`{"batch":[`)
	for i, m := range batch {
		if i > 0 {
			payload.WriteByte(',')
		}
		payload.Write(m)
	}
	payload.WriteString("]}")

	ctx, cancel := context.WithTimeout(c.ctx, c.timeout)
	defer cancel()
	// A request that its own timeout ended says so, as http.Client's error does. The shutdown deadline cancels c.ctx,
	// which ends ctx with context.Canceled instead.
	timedOut := func(err error) error {
		if err != nil && ctx.Err() == context.DeadlineExceeded {
			return timeoutError{err}
		}
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, &payload)
	if err != nil {
		return nil, nil, err
	}
	// Each error names the request by its URL without a password, as http.Client's do.
	fail := func(err error) error { return &url.Error{Op: "Post", URL: req.URL.Redacted(), Err: err} }
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", c.apiKey)
	req.Header.Set("User-Agent", "vexo-go/"+version)
	if user := req.URL.User; user != nil {
		// As http.Client sends it, for a proxy in front of the API that asks for one.
		password, _ := user.Password()
		req.SetBasicAuth(user.Username(), password)
	}
	// A redirect is reported, not followed (SPEC C26): http.Client would resend the POST as a GET without its body
	// after a 301, 302, or 303, and a 200 to that GET would count as delivered. The transport alone never follows
	// one; http.Client would also fail a redirect whose Location it can't parse before CheckRedirect could refuse it.
	transport := http.DefaultTransport
	if transport == nil { // as http.Client reports it
		return nil, nil, fail(errors.New("http: no Client.Transport or DefaultTransport"))
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		// As http.Client does: an https Host that answers plain HTTP is named, not reported as a bad handshake. Only
		// the error itself, not one wrapped by a proxy's CONNECT, which is about the proxy.
		if record, ok := err.(tls.RecordHeaderError); ok && string(record.RecordHeader[:]) == "HTTP/" {
			err = http.ErrSchemeMismatch
		}
		return nil, nil, fail(timedOut(err))
	}
	// For a RoundTripper (a test mock, say) that breaks its contract: no response is an error, as with http.Client,
	// and a nil Body reads as empty.
	if resp == nil {
		return nil, nil, fail(errors.New("the transport returned no response"))
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp, body, timedOut(err)
}

// timeoutError is the error of a request that its own Timeout ended, as http.Client gives it: its message says so, and
// it is a net.Error whose Timeout is true. A url.Error around it is a timeout too, and stays the outermost error.
type timeoutError struct{ err error }

func (e timeoutError) Error() string   { return e.err.Error() + " (Timeout exceeded)" }
func (e timeoutError) Unwrap() error   { return e.err }
func (e timeoutError) Timeout() bool   { return true }
func (e timeoutError) Temporary() bool { return true }

// report sends the messages listed in an API response's dropped or failed list to OnError.
func (c *Client) report(batch []json.RawMessage, results []messageResult, what string) {
	if len(results) == 0 {
		return
	}
	err := &Error{msg: fmt.Sprintf("vexo: %s %d message(s): %s", what, len(results), results[0].Reason)}
	for _, r := range results {
		var m json.RawMessage
		if r.Index >= 0 && r.Index < len(batch) {
			m = batch[r.Index]
		}
		err.Dropped = append(err.Dropped, DroppedMessage{Message: m, Reason: r.Reason})
	}
	c.onError(err)
}

// sleep waits, but never past the shutdown deadline.
func (c *Client) sleep(d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-c.ctx.Done():
	}
}

// rejected reports a batch the API answered with a status other than 2xx. bodyErr, if any, cut the body off.
func rejected(resp *http.Response, body []byte, bodyErr error, batch []json.RawMessage) *Error {
	status := resp.StatusCode
	msg := fmt.Sprintf("vexo: batch rejected with HTTP %d: %s", status, body)
	if status/100 == 3 {
		msg = fmt.Sprintf("vexo: batch rejected with HTTP %d: the SDK doesn't follow redirects; %s", status, checkHost)
		if location := resp.Header.Get("Location"); location != "" {
			msg += " (Location: " + location + ")"
		}
	}
	if bodyErr != nil {
		msg += " (body cut off: " + bodyErr.Error() + ")"
	}
	return &Error{Status: status, Batch: batch, Err: bodyErr, msg: msg}
}

// pick returns the messages of batch at the indexes in results.
func pick(batch []json.RawMessage, results []messageResult) []json.RawMessage {
	var picked []json.RawMessage
	for _, r := range results {
		if r.Index >= 0 && r.Index < len(batch) {
			picked = append(picked, batch[r.Index])
		}
	}
	return picked
}

// backoff is exponential with jitter: half of 1s, 2s, 4s... (capped at 30s) plus a random part of the other half.
func backoff(attempt int) time.Duration {
	base := maxBackoff
	if attempt < 5 {
		base = time.Second << attempt
	}
	return base/2 + time.Duration(rand.Int63n(int64(base/2)+1))
}

// retryAfter reads a Retry-After header, in seconds or as an HTTP date, capped at 60 seconds.
func retryAfter(header string, now time.Time) (time.Duration, bool) {
	if seconds, err := strconv.ParseFloat(header, 64); err == nil {
		if seconds >= 0 { // false for NaN
			return time.Duration(math.Min(seconds, maxRetryAfter.Seconds()) * float64(time.Second)), true
		}
		return 0, false
	}
	if at, err := http.ParseTime(header); err == nil {
		return min(max(at.Sub(now), 0), maxRetryAfter), true
	}
	return 0, false
}
