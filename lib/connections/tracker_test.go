// Copyright (C) 2026 The Syncthing Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

package connections

import (
	"sync"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
)

type fakeTrackerConn struct {
	protocol.Connection
	deviceID protocol.DeviceID
	connID   string
	priority int

	mu     sync.Mutex
	closed bool
	err    error
	done   chan struct{}
}

func newFakeTrackerConn(dev protocol.DeviceID, id string, priority int) *fakeTrackerConn {
	return &fakeTrackerConn{
		deviceID: dev,
		connID:   id,
		priority: priority,
		done:     make(chan struct{}),
	}
}

func (f *fakeTrackerConn) DeviceID() protocol.DeviceID { return f.deviceID }
func (f *fakeTrackerConn) ConnectionID() string        { return f.connID }
func (f *fakeTrackerConn) Priority() int               { return f.priority }
func (f *fakeTrackerConn) String() string              { return f.connID }
func (f *fakeTrackerConn) Close(err error) {
	f.mu.Lock()
	if !f.closed {
		f.closed = true
		f.err = err
		close(f.done)
	}
	f.mu.Unlock()
}

func (f *fakeTrackerConn) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

func TestAccountAddedConnectionUpgradeThreshold(t *testing.T) {
	var tracker deviceConnectionTracker
	dev := protocol.LocalDeviceID
	hello := protocol.Hello{NumConnections: 1}

	// Existing worse connection (priority 40)
	oldWorse := newFakeTrackerConn(dev, "old-worse", 40)
	tracker.accountAddedConnection(oldWorse, hello, 10)

	// Newly added connection must not close itself when upgradeThreshold > 0.
	select {
	case <-oldWorse.done:
		t.Fatal("newly added connection closed itself with positive upgradeThreshold")
	case <-time.After(20 * time.Millisecond):
	}

	// Add a slightly better connection (priority 35); difference is 5 <= threshold (10),
	// so oldWorse (40 <= 35+10) must NOT be closed.
	midConn := newFakeTrackerConn(dev, "mid", 35)
	tracker.accountAddedConnection(midConn, hello, 10)
	select {
	case <-oldWorse.done:
		t.Fatal("connection within upgradeThreshold should not be closed")
	case <-midConn.done:
		t.Fatal("newly added mid connection should not be closed")
	case <-time.After(20 * time.Millisecond):
	}

	// Add a much better connection (priority 10); cutoff is 10+10 = 20,
	// so both oldWorse (40 > 20) and midConn (35 > 20) must be closed, while bestConn stays open.
	bestConn := newFakeTrackerConn(dev, "best", 10)
	tracker.accountAddedConnection(bestConn, hello, 10)

	for _, c := range []*fakeTrackerConn{oldWorse, midConn} {
		select {
		case <-c.done:
		case <-time.After(time.Second):
			t.Fatalf("expected connection %s (priority %d) to be closed", c.connID, c.priority)
		}
	}
	select {
	case <-bestConn.done:
		t.Fatal("best connection should not be closed")
	case <-time.After(20 * time.Millisecond):
	}
}
