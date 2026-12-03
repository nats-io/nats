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
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestObjResultReadTimeoutReturnsErrTimeout(t *testing.T) {
	pr, pw := net.Pipe()
	defer pr.Close()
	defer pw.Close()

	// Exceeding ctx deadline consistently returns nats.ErrTimeout instead of *net.OpError.
	for i := 0; i < 10; i++ {
		dctx, dcancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		res := &objResult{
			r:      pr,
			ctx:    dctx,
			digest: sha256.New(),
			info:   &ObjectInfo{},
		}
		_, derr := res.Read(make([]byte, 16))
		dcancel()
		if !errors.Is(derr, nats.ErrTimeout) {
			t.Fatalf("iteration %d: expected nats.ErrTimeout, got %v (%T)", i, derr, derr)
		}
	}
}
