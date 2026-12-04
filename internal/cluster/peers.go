// Package cluster parses cluster membership configuration.
package cluster

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// ParsePeers parses "1=host:port,2=host:port,..." into an ID -> address map.
func ParsePeers(s string) (map[uint64]string, error) {
	peers := map[uint64]string{}
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idStr, addr, ok := strings.Cut(part, "=")
		if !ok || addr == "" {
			return nil, fmt.Errorf("peer %q: want id=host:port", part)
		}
		id, err := strconv.ParseUint(idStr, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("peer %q: id must be a positive integer", part)
		}
		if _, dup := peers[id]; dup {
			return nil, fmt.Errorf("peer id %d listed twice", id)
		}
		peers[id] = addr
	}
	if len(peers) == 0 {
		return nil, fmt.Errorf("no peers given")
	}
	return peers, nil
}

// IDFromHostname derives a node ID from a StatefulSet pod name such as
// "raftkv-2": the ordinal plus one, since Raft IDs must be non-zero.
func IDFromHostname(host string) (uint64, error) {
	i := strings.LastIndexByte(host, '-')
	if i < 0 {
		return 0, fmt.Errorf("hostname %q has no -<ordinal> suffix", host)
	}
	n, err := strconv.ParseUint(host[i+1:], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("hostname %q has no -<ordinal> suffix", host)
	}
	return n + 1, nil
}

// IDs returns the peer IDs in ascending order.
func IDs(peers map[uint64]string) []uint64 {
	ids := make([]uint64, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}
