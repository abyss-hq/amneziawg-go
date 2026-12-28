// SPDX-License-Identifier: MIT

package device

import (
	"testing"
	"time"
)

func TestPeerStats(t *testing.T) {
	var d Device
	key, other := NoisePublicKey{1}, NoisePublicKey{2}
	p := new(Peer)
	d.peers.keyMap = map[NoisePublicKey]*Peer{key: p}
	first := d.PeerStats(nil)
	if got, ok := first[key]; !ok || got != (PeerCounters{}) || len(first) != 1 {
		t.Fatal("expected a single peer with zero counters")
	}

	p.rxBytes.Store(123)
	p.txBytes.Store(^uint64(0))
	dst := make(map[[NoisePublicKeySize]byte]PeerCounters)
	for _, ns := range []int64{1, 1e9, 1700000000271828182} {
		p.lastHandshakeNano.Store(ns)
		snapshot := d.PeerStats(dst)
		want := PeerCounters{RxBytes: 123, TxBytes: ^uint64(0), LastHandshake: time.Unix(0, ns)}
		if snapshot[key] != want || dst[key] != want {
			t.Fatalf("snapshot %+v, destination %+v, want %+v", snapshot[key], dst[key], want)
		}
		delete(snapshot, key)
		if len(dst) != 0 || len(d.peers.keyMap) != 1 {
			t.Fatal("expected the returned map to alias only the caller's map")
		}
	}

	d.PeerStats(dst)
	delete(d.peers.keyMap, key)
	d.peers.keyMap[other] = new(Peer)
	d.PeerStats(dst)
	if got, ok := dst[other]; !ok || got != (PeerCounters{}) || len(dst) != 1 {
		t.Fatal("expected only the replacement peer with zero counters")
	}
	if got, ok := first[key]; !ok || got != (PeerCounters{}) || len(first) != 1 {
		t.Fatal("an earlier snapshot changed")
	}
	clear(d.peers.keyMap)
	if len(d.PeerStats(dst)) != 0 || len(dst) != 0 {
		t.Fatal("expected an empty snapshot after removing all peers")
	}
}

func BenchmarkPeerStats(b *testing.B) {
	var d Device
	d.peers.keyMap = make(map[NoisePublicKey]*Peer, 1000)
	for i := range 1000 {
		p := new(Peer)
		p.lastHandshakeNano.Store(1700000000271828182)
		d.peers.keyMap[NoisePublicKey{byte(i), byte(i >> 8)}] = p
	}
	dst := d.PeerStats(nil)
	b.ReportAllocs()
	for b.Loop() {
		d.PeerStats(dst)
	}
}
