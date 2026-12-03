package main

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	nats "github.com/nats-io/nats.go"
)

// The Python fixture starts Wisp with the test-only restricted/pw identity.
func TestWispClientErrors(t *testing.T) {
	url := os.Getenv("WISP_TEST_URL")
	if url == "" {
		t.Skip("run through tests/nats_client_integration.py")
	}
	bad, err := nats.Connect(url, nats.UserInfo("restricted", "wrong"), nats.NoReconnect(), nats.Timeout(time.Second))
	if bad != nil {
		bad.Close()
	}
	if !errors.Is(err, nats.ErrAuthorization) {
		t.Fatalf("expected typed auth error, got %v", err)
	}

	failures := make(chan error, 4)
	nc, err := nats.Connect(url, nats.UserInfo("restricted", "pw"), nats.NoReconnect(),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { failures <- err }))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	for _, operation := range []func() error{
		func() error { return nc.Publish("denied", []byte("x")) },
		func() error { _, err := nc.SubscribeSync("denied"); return err },
	} {
		if err := operation(); err != nil {
			t.Fatal(err)
		}
		if err := nc.FlushTimeout(time.Second); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-failures:
			if !errors.Is(err, nats.ErrPermissionViolation) {
				t.Fatalf("unexpected error: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("no asynchronous permission error")
		}
		if !nc.IsConnected() {
			t.Fatal("permission denial closed connection")
		}
	}
	sub, err := nc.SubscribeSync("allowed")
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	if err := nc.Publish("allowed", []byte("still connected")); err != nil {
		t.Fatal(err)
	}
	msg, err := sub.NextMsg(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Data) != "still connected" {
		t.Fatalf("unexpected payload %q", msg.Data)
	}
	headers := nats.Header{}
	headers.Add("Trace", "first")
	headers.Add("Trace", "second")
	if err := nc.PublishMsg(&nats.Msg{Subject: "allowed", Header: headers, Data: []byte("with headers")}); err != nil {
		t.Fatal(err)
	}
	msg, err = sub.NextMsg(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Data) != "with headers" || len(msg.Header.Values("Trace")) != 2 {
		t.Fatalf("headers lost: %+v", msg)
	}
	_, err = nc.Request("missing", nil, time.Second)
	if !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("expected typed no-responders error, got %v", err)
	}

}

// The Python cluster fixture supplies two servers of one mesh, A then B.
func TestWispClusterRequestReply(t *testing.T) {
	urls := os.Getenv("WISP_TEST_URLS")
	if urls == "" {
		t.Skip("run through tests/cluster_integration.py")
	}
	a, b, _ := strings.Cut(urls, ",")
	responder, err := nats.Connect(b, nats.NoReconnect(), nats.Timeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer responder.Close()
	if _, err := responder.QueueSubscribe("svc", "workers", func(m *nats.Msg) {
		_ = m.Respond(append([]byte("echo:"), m.Data...))
	}); err != nil {
		t.Fatal(err)
	}
	if err := responder.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	requester, err := nats.Connect(a, nats.NoReconnect(), nats.Timeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer requester.Close()
	// Interest reaches the other server asynchronously; retry briefly.
	var reply *nats.Msg
	for attempt := 0; attempt < 20; attempt++ {
		reply, err = requester.Request("svc", []byte("hello"), 250*time.Millisecond)
		if err == nil {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	if string(reply.Data) != "echo:hello" {
		t.Fatalf("unexpected reply %q", reply.Data)
	}
	if _, err := requester.Request("nobody.home", nil, 250*time.Millisecond); !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("expected no responders, got %v", err)
	}
	discovered := requester.DiscoveredServers()
	if len(discovered) != 1 || !strings.HasSuffix(discovered[0], strings.TrimPrefix(b, "nats://")) {
		t.Fatalf("expected %s among discovered servers, got %v", b, discovered)
	}
}

func TestWispClientTLSHandshakeFirst(t *testing.T) {
	url := os.Getenv("WISP_TEST_TLS_URL")
	ca := os.Getenv("WISP_TEST_CA")
	if url == "" || ca == "" {
		t.Skip("run through tests/tls_integration.py")
	}
	nc, err := nats.Connect(url, nats.RootCAs(ca), nats.TLSHandshakeFirst(), nats.NoReconnect(), nats.Timeout(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	sub, err := nc.SubscribeSync("tls.first")
	if err != nil {
		t.Fatal(err)
	}
	if err := nc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	if err := nc.Publish("tls.first", []byte("ok")); err != nil {
		t.Fatal(err)
	}
	msg, err := sub.NextMsg(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Data) != "ok" {
		t.Fatalf("unexpected payload %q", msg.Data)
	}
}

// The Python fixture starts Wisp with an NKey responder (queue-scoped sub +
// allow_responses) and a no_auth_user requester.
func TestWispNkeyAndAuthParity(t *testing.T) {
	url := os.Getenv("WISP_TEST_URL")
	pubKey := os.Getenv("WISP_TEST_NKEY")
	seedHex := os.Getenv("WISP_TEST_ED25519_SEED")
	if url == "" || pubKey == "" || seedHex == "" {
		t.Skip("run through tests/nats_client_integration.py")
	}
	seed, err := hex.DecodeString(seedHex)
	if err != nil || len(seed) != ed25519.SeedSize {
		t.Fatalf("invalid seed: %v", err)
	}
	priv := ed25519.NewKeyFromSeed(seed)
	wrongPriv := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))

	// Wrong signature fails with typed authorization error.
	bad, err := nats.Connect(url,
		nats.Nkey(pubKey, func(nonce []byte) ([]byte, error) {
			return ed25519.Sign(wrongPriv, nonce), nil
		}),
		nats.NoReconnect(), nats.Timeout(time.Second))
	if bad != nil {
		bad.Close()
	}
	if !errors.Is(err, nats.ErrAuthorization) {
		t.Fatalf("expected typed auth error for wrong NKey sig, got %v", err)
	}

	// Valid NKey connects and enforces queue permissions + allow_responses.
	svcErrs := make(chan error, 8)
	svc, err := nats.Connect(url,
		nats.Nkey(pubKey, func(nonce []byte) ([]byte, error) {
			return ed25519.Sign(priv, nonce), nil
		}),
		nats.NoReconnect(), nats.Timeout(time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { svcErrs <- err }))
	if err != nil {
		t.Fatalf("NKey connect failed: %v", err)
	}
	defer svc.Close()

	// Disallowed plain sub and wrong queue produce permission errors.
	for _, attempt := range []func() error{
		func() error { _, err := svc.SubscribeSync("svc.req"); return err },
		func() error { _, err := svc.QueueSubscribeSync("svc.req", "other"); return err },
	} {
		if err := attempt(); err != nil {
			t.Fatal(err)
		}
		if err := svc.FlushTimeout(time.Second); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-svcErrs:
			if !errors.Is(err, nats.ErrPermissionViolation) {
				t.Fatalf("expected permission violation, got %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("missing permission violation")
		}
	}

	// Allowed queue subscription receives request and replies via allow_responses.
	if _, err := svc.QueueSubscribe("svc.req", "workers", func(m *nats.Msg) {
		_ = m.Respond(append([]byte("ok:"), m.Data...))
	}); err != nil {
		t.Fatal(err)
	}
	if err := svc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}

	// Unauthenticated client uses no_auth_user and observes AuthRequired() == false.
	anon, err := nats.Connect(url, nats.NoReconnect(), nats.Timeout(time.Second))
	if err != nil {
		t.Fatalf("no_auth_user connect failed: %v", err)
	}
	defer anon.Close()
	if anon.AuthRequired() {
		t.Fatal("expected AuthRequired() to be false with no_auth_user")
	}

	reply, err := anon.Request("svc.req", []byte("ping"), time.Second)
	if err != nil {
		t.Fatalf("request through allow_responses failed: %v", err)
	}
	if string(reply.Data) != "ok:ping" {
		t.Fatalf("unexpected reply %q", reply.Data)
	}
}
