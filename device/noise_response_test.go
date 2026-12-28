/* SPDX-License-Identifier: MIT */

package device

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amnezia-vpn/amneziawg-go/v3/tai64n"
)

// TestConsumeResponseOnce hands the same handshake response to two concurrent
// ConsumeMessageResponse calls, as two handshake workers do when a bind
// delivers a response twice. Exactly one call may return the peer and exactly
// one keypair may be installed: a second one has the same keys and a send
// nonce that starts at zero, which is nonce reuse under one ChaCha20-Poly1305
// key.
//
// The winner derives its keypair and creates the next initiation at once, like
// a queued initiation on a third worker. The loser must not write the old
// transcript over that initiation, so the handshake must still wait for a
// response afterwards. Without the check, or with one of the state alone (and
// not of the ephemeral key), the test fails within the first rounds.
func TestConsumeResponseOnce(t *testing.T) {
	initDev := randDevice(t)
	respDev := randDevice(t)
	defer initDev.Close()
	defer respDev.Close()

	toResp, err := initDev.NewPeer(respDev.staticIdentity.privateKey.publicKey())
	assertNil(t, err)
	toInit, err := respDev.NewPeer(initDev.staticIdentity.privateKey.publicKey())
	assertNil(t, err)
	toResp.Start()
	toInit.Start()

	const rounds = 50
	for round := range rounds {
		// Let the responder take the next initiation at once: rounds are
		// closer together than tai64n's granularity and the flood limit.
		toInit.handshake.mutex.Lock()
		toInit.handshake.lastTimestamp = tai64n.Timestamp{}
		toInit.handshake.lastInitiationConsumption = time.Time{}
		toInit.handshake.mutex.Unlock()

		initMsg, err := initDev.CreateMessageInitiation(toResp)
		assertNil(t, err)
		if respDev.ConsumeMessageInitiation(initMsg) != toInit {
			t.Fatalf("round %d: the responder rejected the initiation", round)
		}
		respMsg, err := respDev.CreateMessageResponse(toInit)
		assertNil(t, err)

		before := toResp.keypairs.Current()
		var (
			accepted, installed atomic.Int32
			wg                  sync.WaitGroup
			start               = make(chan struct{})
		)
		for range 2 {
			wg.Go(func() {
				msg := *respMsg
				<-start
				peer := initDev.ConsumeMessageResponse(&msg)
				if peer == nil {
					return
				}
				accepted.Add(1)
				if peer.BeginSymmetricSession() != nil {
					return
				}
				installed.Add(1)
				if _, err := initDev.CreateMessageInitiation(peer); err != nil {
					t.Errorf("round %d: next initiation: %v", round, err)
				}
			})
		}
		close(start)
		wg.Wait()

		if a, i := accepted.Load(), installed.Load(); a != 1 || i != 1 {
			t.Fatalf("round %d: %d calls accepted the response and %d keypairs were installed, want 1 and 1", round, a, i)
		}
		kp := &toResp.keypairs
		kp.RLock()
		current, previous, next := kp.current, kp.previous, kp.next.Load()
		kp.RUnlock()
		if current == nil || current == before || previous != before || next != nil {
			t.Fatalf("round %d: the keypairs did not rotate exactly once", round)
		}
		if current.localIndex == 0 || initDev.indexTable.Lookup(current.localIndex).keypair != current {
			t.Fatalf("round %d: the current keypair's local index %d does not map to it", round, current.localIndex)
		}
		toResp.handshake.mutex.RLock()
		state := toResp.handshake.state
		toResp.handshake.mutex.RUnlock()
		if state != handshakeInitiationCreated {
			t.Fatalf("round %d: handshake state %v after the next initiation, want %v", round, state, handshakeInitiationCreated)
		}
	}
}
