// SPDX-License-Identifier: MIT

package device

import "time"

// PeerCounters holds traffic totals and the time of the last handshake.
// LastHandshake is zero if the peer has never completed a handshake.
type PeerCounters struct {
	RxBytes, TxBytes uint64
	LastHandshake    time.Time
}

// PeerStats returns a snapshot keyed by peer public key. If dst is nil,
// PeerStats allocates a new map. Otherwise it clears and reuses dst, which
// the caller must own exclusively during the call.
//
// The peer set is stable during the scan. Each counter is read independently
// and may change while the other counters are being read.
func (device *Device) PeerStats(dst map[[NoisePublicKeySize]byte]PeerCounters) map[[NoisePublicKeySize]byte]PeerCounters {
	clear(dst)
	device.ipcMutex.RLock()
	defer device.ipcMutex.RUnlock()
	device.peers.RLock()
	defer device.peers.RUnlock()

	if dst == nil {
		dst = make(map[[NoisePublicKeySize]byte]PeerCounters, len(device.peers.keyMap))
	}
	for key, peer := range device.peers.keyMap {
		var last time.Time
		if ns := peer.lastHandshakeNano.Load(); ns != 0 {
			last = time.Unix(0, ns)
		}
		dst[key] = PeerCounters{RxBytes: peer.rxBytes.Load(), TxBytes: peer.txBytes.Load(), LastHandshake: last}
	}
	return dst
}
