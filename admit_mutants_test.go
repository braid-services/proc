package proc_test

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"slices"
	"testing"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"

	"braid.services/proc"
)

// A node name that is not an IP address is matched against DNS names only,
// even by a certificate whose IP address is empty, which crypto/x509 never
// parses but a caller building its own TLSInfo can pass.
func TestAdmitTLSMatchesNoIPForAName(t *testing.T) {
	admit := proc.AdmitTLS(nil)
	for _, c := range []struct {
		dns   []string
		admit bool
	}{{nil, false}, {[]string{"a"}, true}} {
		cert := &x509.Certificate{DNSNames: c.dns, IPAddresses: []net.IP{{}}}
		ctx := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: credentials.TLSInfo{
			State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}},
		}})
		if _, err := admit(ctx, proc.NodeID{Name: "a"}); (err == nil) != c.admit {
			t.Errorf("DNS names %v: %v", c.dns, err)
		}
	}
}

// The zero Op is none of the ops a Policy judges.
func TestTheZeroOpIsNoOp(t *testing.T) {
	ops := []proc.Op{proc.OpSend, proc.OpCall, proc.OpMonitor, proc.OpExit}
	if slices.Contains(ops, 0) || len(slices.Compact(slices.Sorted(slices.Values(ops)))) != len(ops) {
		t.Fatal(ops)
	}
	if s := proc.Op(0).String(); s != "op(0)" {
		t.Error(s)
	}
}

// A verified chain with no certificate in it is no certificate: refused,
// never a panic.
func TestAdmitTLSRefusesAnEmptyChain(t *testing.T) {
	ctx := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: credentials.TLSInfo{
		State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{}}},
	}})
	if _, err := proc.AdmitTLS(nil)(ctx, proc.NodeID{Name: "a"}); err == nil {
		t.Fatal("admitted")
	}
}
