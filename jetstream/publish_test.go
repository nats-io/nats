// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package jetstream

import (
	"math/rand"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// The ack-timeout path must release the publisher lock before calling the
// error handler, so the handler can republish the message.
func TestPublishAsyncAckTimeoutErrHandlerRepublish(t *testing.T) {
	// Reserve a port with no server behind it so the connection stays in
	// its initial reconnecting state and buffers publishes.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	addr := l.Addr().String()
	l.Close()

	nc, err := nats.Connect("nats://"+addr,
		nats.RetryOnFailedConnect(true),
		nats.ReconnectWait(time.Hour),
		nats.MaxReconnects(-1),
	)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	defer nc.Close()

	var calls atomic.Int32
	republished := make(chan error, 1)
	js, err := New(nc,
		WithPublishAsyncTimeout(50*time.Millisecond),
		WithPublishAsyncErrHandler(func(js JetStream, m *nats.Msg, err error) {
			if calls.Add(1) != 1 {
				return
			}
			_, perr := js.PublishMsgAsync(m)
			republished <- perr
		}),
	)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if _, err := js.PublishAsync("FOO.A", []byte("hello")); err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	select {
	case err := <-republished:
		if err != nil {
			t.Fatalf("Unexpected error when republishing: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Republish from the error handler deadlocked")
	}

	pending := make(chan int, 1)
	go func() { pending <- js.PublishAsyncPending() }()
	select {
	case <-pending:
	case <-time.After(time.Second):
		t.Fatal("Publisher lock is still held after the error handler returned")
	}
}

// clearPAF frees a pending slot; stalled registerPAF callers must be woken
// instead of sitting out the full stallWait.
func TestRegisterPAFUnstallOnClear(t *testing.T) {
	const maxPending = 1
	js := &jetStream{
		publisher: &jetStreamClient{
			asyncPublisherOpts: asyncPublisherOpts{maxpa: maxPending},
			asyncPublishContext: asyncPublishContext{
				replyPrefix: "test.",
				rr:          rand.New(rand.NewSource(1)),
			},
		},
	}

	paf0 := &pubAckFuture{jsClient: js.publisher}
	reply0, err := js.registerPAF(paf0, time.Second)
	if err != nil {
		t.Fatalf("registerPAF: %v", err)
	}
	id0 := reply0[len(js.publisher.replyPrefix):]

	done := make(chan error, 1)
	go func() {
		paf := &pubAckFuture{jsClient: js.publisher}
		_, err := js.registerPAF(paf, time.Second)
		done <- err
	}()

	// Let the goroutine reach the stall wait.
	time.Sleep(20 * time.Millisecond)
	js.clearPAF(id0)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected registerPAF to succeed after clearPAF, got %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("registerPAF did not wake after clearPAF")
	}
}
