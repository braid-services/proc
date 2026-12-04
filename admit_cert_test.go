package proc_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"strings"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
)

// mtlsNode is startTLSNode, stopped when the test ends.
func mtlsNode(t *testing.T, name string, cert tls.Certificate, ca *testCA, lns map[string]*bufconn.Listener) *proc.Node {
	t.Helper()
	n, stop := startTLSNode(name, cert, ca.pool, lns)
	t.Cleanup(stop)
	return n
}

// Guards I17.
func TestAdmitByCertificate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ca := newTestCA()
		lns := map[string]*bufconn.Listener{}
		for _, name := range []string{"a", "b", "c"} {
			lns[name] = bufconn.Listen(1 << 20)
		}
		a := mtlsNode(t, "a", ca.issue("a"), ca, lns)
		b := mtlsNode(t, "b", ca.issue("b"), ca, lns)
		// c's certificate names another node: what it claims is not proven.
		c := mtlsNode(t, "c", ca.issue("someone-else"), ca, lns)
		e := spawnEcho(t, b)

		// Each certificate names its node: admitted.
		if r, err := e.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil || r.N != 2 {
			t.Fatalf("a to b: %v %v", r, err)
		}
		// c's dial reaches b's server, whose TLS name checks out, and b
		// refuses c, whose certificate does not name it.
		_, err := e.Call[*testpb.Pong](ctx(t), c, &testpb.Ping{N: 1})
		if le, ok := errors.AsType[*proc.LinkError](err); !ok || status.Code(le.Err) != codes.PermissionDenied {
			t.Fatalf("c to b: %v", err)
		}
	})
}

// A dial takes a server whose certificate names the node dialed exactly: a
// wildcard, which crypto/tls's check of ServerName matches, does not.
func TestADialMatchesTheServerExactly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ca := newTestCA()
		lns := map[string]*bufconn.Listener{"a.prod": bufconn.Listen(1 << 20), "b.prod": bufconn.Listen(1 << 20)}
		a := mtlsNode(t, "a.prod", ca.issue("a.prod"), ca, lns)
		mtlsNode(t, "b.prod", ca.issue("*.prod"), ca, lns)
		err := proc.AddrOf[*testpb.Ping](proc.Name{Node: "b.prod", Name: "x"}).Send(ctx(t), a, &testpb.Ping{})
		if le, ok := errors.AsType[*proc.LinkError](err); !ok || status.Code(le.Err) != codes.Unavailable ||
			!strings.Contains(err.Error(), "the certificate does not name node") {
			t.Fatalf("a to b: %v", err)
		}
	})
}

// A certificate names a node exactly: no wildcard, no other case.
func TestAdmitByCertificateMatchesExactly(t *testing.T) {
	admit := admitByCertificate
	with := func(cert *x509.Certificate) context.Context {
		return peer.NewContext(t.Context(), &peer.Peer{AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{
			VerifiedChains: [][]*x509.Certificate{{cert}},
		}}})
	}
	cases := []struct {
		cert  *x509.Certificate
		node  string
		admit bool
	}{
		{&x509.Certificate{DNSNames: []string{"orders-1"}}, "orders-1", true},
		{&x509.Certificate{DNSNames: []string{"orders-1"}}, "ORDERS-1", false},
		{&x509.Certificate{DNSNames: []string{"orders-1"}}, "orders-1.", false},
		{&x509.Certificate{DNSNames: []string{"*.prod"}}, "orders.prod", false},
		{&x509.Certificate{IPAddresses: []net.IP{net.ParseIP("10.0.0.5")}}, "10.0.0.5", true},
		{&x509.Certificate{IPAddresses: []net.IP{net.ParseIP("10.0.0.5")}}, "10.0.0.6", false},
		{&x509.Certificate{IPAddresses: []net.IP{net.ParseIP("2001:db8::1")}}, "2001:DB8::1", true},
		{&x509.Certificate{IPAddresses: []net.IP{net.ParseIP("2001:db8::1")}}, "orders-1", false},
	}
	for _, tc := range cases {
		if _, err := admit(with(tc.cert), proc.NodeID{Name: tc.node}); (err == nil) != tc.admit {
			t.Errorf("%v %v for %q: %v", tc.cert.DNSNames, tc.cert.IPAddresses, tc.node, err)
		}
	}
}

func TestAdmitByCertificateWithoutAVerifiedCertificate(t *testing.T) {
	admit := admitByCertificate
	peerB := proc.NodeID{Name: "b"}
	if _, err := admit(t.Context(), peerB); err == nil {
		t.Fatal("admitted with no peer")
	}
	plain := peer.NewContext(t.Context(), &peer.Peer{})
	if _, err := admit(plain, peerB); err == nil {
		t.Fatal("admitted without TLS")
	}
	unverified := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: credentials.TLSInfo{}})
	if _, err := admit(unverified, peerB); err == nil {
		t.Fatal("admitted without a verified chain")
	}
	if pol, err := proc.AdmitAll(t.Context(), peerB); pol != nil || err != nil {
		t.Fatalf("AdmitAll: %v %v", pol, err)
	}
}

// A node name that is not an IP address is matched against DNS names only,
// even by a certificate whose IP address is empty, which crypto/x509 never
// parses but a caller building its own TLSInfo can pass.
func TestAdmitByCertificateMatchesNoIPForAName(t *testing.T) {
	admit := admitByCertificate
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

// A verified chain with no certificate in it is no certificate: refused,
// never a panic.
func TestAdmitByCertificateRefusesAnEmptyChain(t *testing.T) {
	ctx := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: credentials.TLSInfo{
		State: tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{}}},
	}})
	if _, err := admitByCertificate(ctx, proc.NodeID{Name: "a"}); err == nil {
		t.Fatal("admitted")
	}
}
