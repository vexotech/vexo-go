package vexo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
)

// Tests may connect only to this machine: a connection through http.DefaultTransport to any other host fails before a
// byte leaves the process, so no test can reach Vexo's production API (api.vexo.co, the default Host), as tests of
// another Vexo SDK did once and nearly did again. The client sends through http.DefaultTransport (noRedirects only
// wraps it), and so do the tests; a test that swaps in its own RoundTripper sends nothing. A test that dialed by other
// means (net.Dial, a transport of its own) wouldn't be guarded; none does. TestMain turns the default transport's proxy off, since DialContext would see
// only a proxy's address, and the proxy would be asked to CONNECT to the real host (HTTPS_PROXY pointing at a local
// proxy, say). It then wraps DialContext, which gets the host name before it is looked up. Each refused attempt fails
// the run, unless the canary test took it.
func TestMain(m *testing.M) {
	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok || transport.DialContext == nil || transport.DialTLSContext != nil {
		fmt.Fprintln(os.Stderr, "loopback-only guard: http.DefaultTransport doesn't dial through DialContext")
		os.Exit(1)
	}
	transport.Proxy = nil // no test goes through a proxy: ProxyFromEnvironment never proxies a loopback host
	dial := transport.DialContext
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if err := loopbackOnly(addr); err != nil {
			return nil, err
		}
		return dial(ctx, network, addr)
	}
	code := m.Run()
	for _, err := range takeRefused() {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}

var refused struct {
	sync.Mutex
	errs []error
}

func loopbackOnly(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	switch host {
	case "127.0.0.1", "::1", "localhost", "": // "": this machine, as net.Dial reads an empty host
		return nil
	}
	err = fmt.Errorf("loopback-only guard: a test tried to connect to %s; tests may connect only to 127.0.0.1, "+
		"::1 and localhost", host)
	refused.Lock()
	defer refused.Unlock()
	refused.errs = append(refused.errs, err)
	return err
}

// takeRefused returns the attempts refused since the last call, which then no longer fail the run.
func takeRefused() []error {
	refused.Lock()
	defer refused.Unlock()
	errs := refused.errs
	refused.errs = nil
	return errs
}

func TestTheLoopbackOnlyGuardRefusesAConnectionToAVexoHostBeforeItIsMade(t *testing.T) {
	// The canary. The guard refuses the default Host, checked directly: no test sends to it, so a guard that stops
	// covering the client can't make this test the one that reaches production. A batch goes end to end to a name
	// that can never resolve (.invalid, RFC 2606) and is refused, before it is looked up, with the guard's message.
	// The attempts are taken so that they don't fail the run.
	if err := loopbackOnly("api.vexo.co:443"); err == nil || !strings.Contains(err.Error(), "connect to api.vexo.co; ") {
		t.Errorf("the guard let api.vexo.co through: %v", err)
	}
	const message = "loopback-only guard: a test tried to connect to vexo-guard-canary.invalid; "
	c, errs := newClient(t, "https://vexo-guard-canary.invalid", Config{MaxRetries: -1})
	must(t, c.Capture(Capture{DistinctID: "u", Event: "a"}))
	must(t, c.Flush(context.Background()))

	if got := errs.vexoErrors(t); len(got) != 1 || !strings.Contains(got[0].Error(), message) {
		t.Errorf("errors = %v, want one with %q", got, message)
	}
	if got := takeRefused(); len(got) != 2 {
		t.Errorf("refused %v, want api.vexo.co and the batch's attempt", got)
	}
	if http.DefaultTransport.(*http.Transport).Proxy != nil {
		t.Error("the default transport has a proxy: the guard would see only the proxy's address")
	}
}

func TestTheLoopbackOnlyGuardFailsTheRunWhenARefusalIsLeft(t *testing.T) {
	// A refusal that no test takes fails the run, even when every test passes: the test binary runs again, on this
	// test alone, with the child's part switched on.
	if os.Getenv("VEXO_LOOPBACK_ONLY_CHILD") == "1" {
		_ = loopbackOnly("vexo-guard-canary.invalid:443")
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestTheLoopbackOnlyGuardFailsTheRunWhenARefusalIsLeft$")
	cmd.Env = append(os.Environ(), "VEXO_LOOPBACK_ONLY_CHILD=1")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 ||
		!strings.Contains(string(out), "loopback-only guard: a test tried to connect to vexo-guard-canary.invalid; ") {
		t.Errorf("the child ended with %v and wrote %q, want exit status 1 and the refusal", err, out)
	}
}
