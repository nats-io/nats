// Copyright 2012-2026 The NATS Authors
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

package nats

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// TestObjResultCloseUnblocksRead is a regression test for
// https://github.com/nats-io/nats.go/issues/2273: objResult.Read used to
// hold o.Lock() across the blocking net.Conn.Read, so a concurrent
// objResult.Close() deadlocked on the same mutex instead of closing the
// connection to unblock the read. Close must now return promptly and
// the blocked Read must fail once the connection is closed.
func TestObjResultCloseUnblocksRead(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		// Hold the server side open until the client closes the
		// connection; never time out, so the client-side Read stays
		// blocked for as long as the test needs it to.
		_, _ = io.Copy(io.Discard, conn)
	}()

	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res := &objResult{r: clientConn, ctx: ctx, readTimeout: 5 * time.Second}

	readDone := make(chan error, 1)
	go func() {
		_, err := res.Read(make([]byte, 64))
		readDone <- err
	}()
	// Give Read a chance to block inside the underlying conn read.
	time.Sleep(100 * time.Millisecond)

	start := time.Now()
	closeDone := make(chan error, 1)
	go func() { closeDone <- res.Close() }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close() returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Close() blocked for %v while Read() was in progress", time.Since(start))
	}
	t.Logf("Close() returned after %v", time.Since(start))

	select {
	case err := <-readDone:
		if err == nil {
			t.Fatal("expected Read() to fail after Close(), got nil error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Read() did not return after Close()")
	}
}
