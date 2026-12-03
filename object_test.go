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

package nats

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"testing"
	"time"
)

func TestObjResultReadTimeoutDoesNotShadowContext(t *testing.T) {
	pr, pw := net.Pipe()
	defer pr.Close()
	defer pw.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	res := &objResult{
		r:           pr,
		ctx:         ctx,
		readTimeout: 15 * time.Millisecond,
		digest:      sha256.New(),
		info:        &ObjectInfo{},
	}

	// While ctx is live and has no deadline, hitting readTimeout returns (0, nil).
	n, err := res.Read(make([]byte, 16))
	if n != 0 || err != nil {
		t.Fatalf("expected (0, nil) on live context after readTimeout, got (%d, %v)", n, err)
	}

	// Canceling ctx yields context.Canceled rather than a raw net.OpError.
	cancel()
	_, err = res.Read(make([]byte, 16))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled after cancel, got %v", err)
	}

	// Exceeding ctx deadline consistently returns ErrTimeout instead of i/o timeout.
	for i := 0; i < 10; i++ {
		dctx, dcancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		dres := &objResult{
			r:           pr,
			ctx:         dctx,
			readTimeout: time.Second,
			digest:      sha256.New(),
			info:        &ObjectInfo{},
		}
		_, derr := dres.Read(make([]byte, 16))
		dcancel()
		if !errors.Is(derr, ErrTimeout) {
			t.Fatalf("iteration %d: expected ErrTimeout, got %v (%T)", i, derr, derr)
		}
	}
}
