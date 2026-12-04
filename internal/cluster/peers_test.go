package cluster

import "testing"

func TestParsePeers(t *testing.T) {
	p, err := ParsePeers("1=a:1, 2=b:2,3=c:3")
	if err != nil || len(p) != 3 || p[2] != "b:2" {
		t.Fatalf("got %v, %v", p, err)
	}
	for _, bad := range []string{"", "x=a:1", "0=a:1", "1=", "1=a:1,1=b:2", "1"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Errorf("ParsePeers(%q) succeeded, want error", bad)
		}
	}
}

func TestIDFromHostname(t *testing.T) {
	cases := map[string]uint64{"raftkv-0": 1, "my-release-raftkv-4": 5}
	for host, want := range cases {
		if got, err := IDFromHostname(host); err != nil || got != want {
			t.Errorf("IDFromHostname(%q) = %d, %v; want %d", host, got, err, want)
		}
	}
	for _, bad := range []string{"raftkv", "raftkv-x", "laptop"} {
		if _, err := IDFromHostname(bad); err == nil {
			t.Errorf("IDFromHostname(%q) succeeded, want error", bad)
		}
	}
}
