package proc_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
)

// verifyNode checks that the verified certificate of cs names node: a DNS
// subject alternative name equal to the node's name, or an IP one equal to
// the address the name is. The match is exact, with no wildcard and no case
// folded (so name nodes in lower case): a certificate that named more than
// one node would let its holder claim any of them, and with a newer
// incarnation shut the real one out of every node it reaches.
func verifyNode(cs tls.ConnectionState, node string) error {
	if len(cs.VerifiedChains) == 0 || len(cs.VerifiedChains[0]) == 0 {
		return errors.New("no verified certificate")
	}
	cert, ip := cs.VerifiedChains[0][0], net.ParseIP(node)
	if !slices.Contains(cert.DNSNames, node) && (ip == nil || !slices.ContainsFunc(cert.IPAddresses, ip.Equal)) {
		return fmt.Errorf("the certificate does not name node %q", node)
	}
	return nil
}

// admitByCertificate is a Config.Admit for mutual TLS: it admits a peer
// whose verified client certificate names the node the peer claims to be,
// so the server must verify client certificates
// (tls.RequireAndVerifyClientCert), or it admits no peer. It proves who
// dialed this node; who this node dials, the dial's credentials check.
func admitByCertificate(ctx context.Context, id proc.NodeID) (proc.Policy, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, errors.New("no peer")
	}
	info, _ := p.AuthInfo.(credentials.TLSInfo) // not TLS: no verified chain
	if err := verifyNode(info.State, id.Name); err != nil {
		return nil, err
	}
	return nil, nil // no Policy: the peer may ask anything of any process
}

// startTLSNode starts node name behind a gRPC server of its own on
// listeners[name], with cert as its certificate both ways, and ca as the
// authority it trusts for its peers'. stop stops both.
func startTLSNode(name string, cert tls.Certificate, ca *x509.CertPool, listeners map[string]*bufconn.Listener) (node *proc.Node, stop func()) {
	// The server asks every client for a certificate and verifies it, so
	// Admit finds a verified chain for each peer let in. Its flow-control
	// windows are fixed, as Register asks.
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    ca,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	})), grpc.InitialWindowSize(1<<20), grpc.InitialConnWindowSize(1<<20))
	node, err := proc.NewNode(proc.Config{
		Name: name,
		Resolver: proc.ResolverFunc(func(_ context.Context, node string) (string, error) {
			return "passthrough:///" + node, nil // the address is the node's name
		}),
		Admit: admitByCertificate,
		// A dial presents this node's certificate, and takes the peer's
		// server only if its certificate names the node dialed: crypto/tls
		// checks ServerName, a wildcard matching, and VerifyConnection
		// checks it exactly.
		DialOptions: func(node string) []grpc.DialOption {
			return []grpc.DialOption{
				grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
					Certificates:     []tls.Certificate{cert},
					RootCAs:          ca,
					ServerName:       node,
					VerifyConnection: func(cs tls.ConnectionState) error { return verifyNode(cs, node) },
				})),
				grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
					ln, ok := listeners[addr] // the network, in memory
					if !ok {
						return nil, fmt.Errorf("no node at %q", addr)
					}
					return ln.DialContext(ctx)
				}),
			}
		},
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		panic(err)
	}
	node.Register(srv)
	var serving sync.WaitGroup
	serving.Go(func() { _ = srv.Serve(listeners[name]) })
	if err := node.Start(context.Background()); err != nil {
		panic(err)
	}
	return node, func() {
		_ = node.Stop(context.Background())
		srv.Stop()
		serving.Wait()
	}
}

func ExampleConfig_mutualTLS() {
	ca := newTestCA() // an authority that signs a certificate for each node
	listeners := map[string]*bufconn.Listener{}
	for _, name := range []string{"a", "b", "c"} {
		listeners[name] = bufconn.Listen(1 << 20)
	}
	a, stopA := startTLSNode("a", ca.issue("a"), ca.pool, listeners)
	defer stopA()
	b, stopB := startTLSNode("b", ca.issue("b"), ca.pool, listeners)
	defer stopB()
	// c's certificate is signed by the same authority, for another name.
	c, stopC := startTLSNode("c", ca.issue("someone-else"), ca.pool, listeners)
	defer stopC()

	greeter, err := b.Spawn(func(p *proc.Process[*wrapperspb.StringValue]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			_ = m.Reply(wrapperspb.String("hello "+m.Body.GetValue()), nil)
		}
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// a's certificate names a: b admits it.
	greeting, err := greeter.Call[*wrapperspb.StringValue](ctx, a, wrapperspb.String("a"))
	fmt.Println(greeting.GetValue(), err)

	// c's does not name c: b refuses its link.
	_, err = greeter.Call[*wrapperspb.StringValue](ctx, c, wrapperspb.String("c"))
	fmt.Println(linkCode(err))

	// Nor does c's server certificate: a's dial to c refuses c's server.
	_, err = proc.Named[*wrapperspb.StringValue]("c", "anyone").Call[*wrapperspb.StringValue](ctx, a, wrapperspb.String("a"))
	fmt.Println(linkCode(err))
	// Output:
	// hello a <nil>
	// PermissionDenied
	// Unavailable
}

// linkCode is the gRPC code of the link error err is, or err.
func linkCode(err error) any {
	if le, ok := errors.AsType[*proc.LinkError](err); ok {
		return status.Code(le.Err)
	}
	return err
}

// testCA is a certificate authority for the example, held in memory. Its
// certificates are valid from 1970, since the clock in a synctest bubble,
// where tests use it too, starts in 2000.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

// newTestCA makes an authority. It panics on errors that crypto/rand and
// these templates never cause.
func newTestCA() *testCA {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial(), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Unix(0, 0), NotAfter: time.Unix(1<<32, 0),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		panic(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testCA{cert: cert, key: key, pool: pool}
}

// issue makes a certificate, for a client and a server, that names dnsName.
func (ca *testCA) issue(dnsName string) tls.Certificate {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial(), Subject: pkix.Name{CommonName: dnsName}, DNSNames: []string{dnsName},
		NotBefore: time.Unix(0, 0), NotAfter: time.Unix(1<<32, 0),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		panic(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// serial is a random 128-bit serial number.
func serial() *big.Int {
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		panic(err)
	}
	return n
}
