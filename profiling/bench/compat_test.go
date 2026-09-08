package main

import (
	"errors"
	"os"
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
