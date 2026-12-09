package proc_test

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// Tests of docs/INVARIANTS.md's invariants: each fails when the invariant it
// guards is broken.

// sessions is n's count of its ended sessions with peer, as its outbound
// link shows it; ok is false while it has none.
func sessions(n *proc.Node, peer string) (count uint64, ok bool) {
	for _, l := range n.Info().Links {
		if l.Peer.Name == peer && l.Outbound && l.State == proc.LinkUp {
			return l.Sessions, true
		}
	}
	return 0, false
}

// Both ends count the same ended sessions, whichever end ends one and
// whichever restarts: once each has linked to the other again, their counts
// agree. The restarted node links first, so that the count its new
// incarnation starts from is the one taken.
// Guards I08.
func TestBothEndsCountTheSameSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		echoA := spawnEcho(t, a)
		// A call from b to a's echo links b to a, and its answer a to b.
		check := func(b *proc.Node, step string) {
			t.Helper()
			if _, err := echoA.Call[*testpb.Pong](t.Context(), b, &testpb.Ping{N: 1}); err != nil {
				t.Fatalf("%s: %v", step, err)
			}
			synctest.Wait()
			ca, okA := sessions(a, "b")
			cb, okB := sessions(b, "a")
			if !okA || !okB || ca != cb {
				t.Fatalf("%s: a counts %d ended sessions with b (linked: %v), b %d with a (linked: %v)", step, ca, okA, cb, okB)
			}
		}
		b := c.Node("b")
		check(b, "the first session")
		a.Disconnect("b")
		synctest.Wait()
		check(b, "after a ended it")
		b.Disconnect("a")
		synctest.Wait()
		check(b, "after b ended it")
		c.Stop("b")
		check(c.Restart("b"), "after b restarted")
		c.Kill("b")
		check(c.Restart("b"), "after b was killed and restarted")
	})
}

// A session's start is announced once, whichever end links first: here the
// peer does, and the answer brings up the link the other way.
// Guards I11.
func TestLinkUpOnceWhenThePeerLinksFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &countingHooks{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Hooks = []proc.Hooks{h.hooks()}
			}
		})}, "a", "b")
		a := c.Node("a")
		echoA := spawnEcho(t, a)
		if _, err := echoA.Call[*testpb.Pong](t.Context(), c.Node("b"), &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		a.Disconnect("b")
		synctest.Wait()
		if up, down := h.linkUps.Load(), h.linkDowns.Load(); up != 1 || down != 1 {
			t.Fatalf("%d link-ups and %d link-downs for one session", up, down)
		}
	})
}

// An Exited gets into a mailbox its limit holds full: the process traps
// exits, and its mailbox is full when the process it is linked to ends.
// Guards I16.
func TestAnExitedGetsPastAFullMailbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		target := spawnEcho(t, n)
		start := make(chan struct{})
		got := make(chan proc.Msg[proto.Message], 4)
		p, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			p.SetTrapExit(true)
			p.Link(target)
			<-start
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m
			}
		}, proc.WithMailboxLimit(1))
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // linked, and taking nothing
		if err := p.Send(t.Context(), n, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		if err := target.Send(t.Context(), n, &testpb.Ping{N: 0}); err != nil { // it ends, normally
			t.Fatal(err)
		}
		synctest.Wait()
		close(start)
		synctest.Wait()
		close(got)
		exiteds := 0
		for m := range got {
			if m.Exited != nil {
				exiteds++
			}
		}
		if exiteds != 1 {
			t.Fatalf("%d Exiteds got past a full mailbox", exiteds)
		}
	})
}

// What a Policy refuses is answered as for a process that does not exist: a
// call fails with ErrNoProc, a monitor gets Down{noproc}, and an exit never
// reaches the process.
// Guards I17.
func TestWhatAPolicyRefusesIsNoProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := admitted(t, func(proc.Op, string) bool { return false })
		a, b := c.Node("a"), c.Node("b")
		target := spawnEcho(t, b)
		if _, err := target.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("call: %v", err)
		}
		p, downs := watcher(t, a)
		p.Monitor(target.PID())
		if m := recv(t, downs); m.Down == nil || m.Down.Reason != proc.ReasonNoProc {
			t.Fatalf("monitor: %+v", m)
		}
		if err := a.Exit(ctx(t), target.PID(), "stop"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, ok := b.Process(target.PID()); !ok {
			t.Fatal("a refused exit ended the process")
		}
	})
}

// A call returns once what its callee sent the caller before answering is in
// the caller's mailbox, in order, the callee on the caller's node or another:
// sends enough to take several frames, written while the reply is queued.
// Guards I35.
func TestAReplyComesAfterWhatItsCalleeSentBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		const sent = 1000
		for _, at := range []string{"a", "b"} {
			callee, err := c.Node(at).Spawn(func(p *proc.Process[*testpb.Ping]) error {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				padded := proc.WithMetadata(t.Context(), proc.Metadata{"pad": strings.Repeat("x", 4<<10)})
				for i := range sent {
					if err := proc.AddrOf[*testpb.Ping](m.From).Send(padded, p, &testpb.Ping{N: int64(i)}); err != nil {
						return err
					}
				}
				return m.Reply(&testpb.Pong{}, nil)
			})
			if err != nil {
				t.Fatal(err)
			}
			queued := make(chan int, 1)
			if _, err := c.Node("a").Spawn(func(p *proc.Process[*testpb.Ping]) error {
				if _, err := callee.Call[*testpb.Pong](ctx(t), p, &testpb.Ping{}); err != nil {
					t.Errorf("callee on %s: %v", at, err)
					queued <- -1
					return nil
				}
				n := 0
				for ; n < sent; n++ {
					if m, err := p.ReceiveTimeout(0); err != nil || m.Body.GetN() != int64(n) {
						break
					}
				}
				queued <- n
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if n := within(t, queued, "the caller's count"); n != sent {
				t.Fatalf("callee on %s: %d of its %d sends were queued, in order, when its reply came", at, n, sent)
			}
		}
	})
}

// A call no handler answered fails with the sentinel itself, the callee on
// the caller's node or another: ErrNoProc for a process that exits first or
// does not exist, or that a Policy refuses, ErrType, ErrMailboxFull. One a
// handler answered with an error is a *RemoteError, which errors.Is matches
// with a sentinel of the same text.
// Guards I36.
func TestAnUnansweredCallFailsWithTheSentinel(t *testing.T) {
	type call struct {
		what     string
		to       proc.Addr[*testpb.Ping]
		want     error
		answered bool
	}
	check := func(t *testing.T, from *proc.Node, at string, calls []call) {
		t.Helper()
		for _, tc := range calls {
			_, err := tc.to.Call[*testpb.Pong](ctx(t), from, &testpb.Ping{})
			_, remote := errors.AsType[*proc.RemoteError](err)
			if !errors.Is(err, tc.want) || remote != tc.answered {
				t.Errorf("%s on %s: %v, a RemoteError: %v; want %v", tc.what, at, err, remote, tc.want)
			}
		}
	}
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		for _, at := range []string{"a", "b"} {
			n := c.Node(at)
			spawn := func(fn func(*proc.Process[*testpb.Ping]) error, opts ...proc.SpawnOption) proc.Addr[*testpb.Ping] {
				addr, err := n.Spawn(fn, opts...)
				if err != nil {
					t.Fatal(err)
				}
				return addr
			}
			answers := spawn(func(p *proc.Process[*testpb.Ping]) error {
				for {
					m, err := p.Receive()
					if err != nil {
						return err
					}
					_ = m.Reply(nil, proc.ErrNoProc)
				}
			})
			exits := spawn(func(p *proc.Process[*testpb.Ping]) error {
				_, err := p.Receive()
				return err
			})
			full := spawn(func(p *proc.Process[*testpb.Ping]) error {
				<-p.Context().Done() // takes nothing
				return nil
			}, proc.WithMailboxLimit(1))
			if err := full.Send(ctx(t), a, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
			pongs, err := n.Spawn(func(p *proc.Process[*testpb.Pong]) error {
				_, err := p.Receive()
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			check(t, a, at, []call{
				{"a handler's ErrNoProc", answers, proc.ErrNoProc, true},
				{"the callee's exit", exits, proc.ErrNoProc, false},
				{"no such process", proc.Named[*testpb.Ping](at, "nobody"), proc.ErrNoProc, false},
				{"another type", proc.AddrOf[*testpb.Ping](pongs.PID()), proc.ErrType, false},
				{"a full mailbox", full, proc.ErrMailboxFull, false},
			})
		}
	})
	synctest.Test(t, func(t *testing.T) {
		c := admitted(t, func(proc.Op, string) bool { return false })
		check(t, c.Node("a"), "b", []call{{"a Policy's refusal", spawnEcho(t, c.Node("b")), proc.ErrNoProc, false}})
	})
}

// A send to a process of this node allocates nothing, once the mailbox's two
// buffers have grown to what it holds at once: the program's count of
// allocations does not move over a round of sends and the process taking
// them. The process holds between rounds, so each round's sends wait in the
// mailbox together.
// Guards I19.
func TestALocalSendAllocatesNothing(t *testing.T) {
	const sends = 1000
	n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	hold, held := make(chan struct{}), make(chan struct{})
	sink, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if m.Body.GetN() < 0 { // the last of a round
				held <- struct{}{}
				select {
				case <-hold:
				case <-p.Context().Done():
					return nil
				}
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, ping, last := context.Background(), &testpb.Ping{N: 1}, &testpb.Ping{N: -1}
	if err := sink.Send(ctx, n, last); err != nil {
		t.Fatal(err)
	}
	<-held
	round := func() {
		for range sends {
			_ = sink.Send(ctx, n, ping)
		}
		_ = sink.Send(ctx, n, last)
		hold <- struct{}{}
		<-held
	}
	round() // the producers' buffer grows, and goes to the process
	round() // so does the other
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	round()
	runtime.ReadMemStats(&after)
	if allocs := after.Mallocs - before.Mallocs; allocs != 0 {
		t.Fatalf("%d allocations over %d local sends", allocs, sends+1)
	}
}

// reentrantHooks calls back into its node from every hook: Info takes the
// node's lock, Processes each process's, and Demonitor the lock of a process
// the hook names, if the test put it in procs (one that has exited, which
// Processes no longer lists, included). A hook run under any of those locks
// would wait on itself. The calls run on a goroutine of their own, which the
// hook gives up on after a while, so that such a hook fails the test rather
// than hang it.
type reentrantHooks struct {
	n     atomic.Pointer[proc.Node]
	procs sync.Map // proc.PID -> interface{ Demonitor(proc.Ref) }

	mu    sync.Mutex
	ran   map[string]bool
	stuck []string
}

// hooks are its methods, as Hooks.
func (h *reentrantHooks) hooks() proc.Hooks {
	return proc.Hooks{
		OnSpawn: h.OnSpawn, OnExit: h.OnExit, OnSend: h.OnSend, OnReceive: h.OnReceive,
		OnDeadLetter: h.OnDeadLetter, OnLinkUp: h.OnLinkUp, OnLinkDown: h.OnLinkDown,
		OnMemberUp: h.OnMemberUp, OnMemberDown: h.OnMemberDown,
	}
}

func (h *reentrantHooks) enter(hook string, named ...proc.PID) {
	n := h.n.Load()
	if n == nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = n.Info()
		_ = n.Processes()
		for _, pid := range named {
			if p, ok := h.procs.Load(pid); ok {
				p.(interface{ Demonitor(proc.Ref) }).Demonitor(proc.Ref{})
			}
		}
	}()
	stuck := false
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		stuck = true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ran[hook] = true
	if stuck {
		h.stuck = append(h.stuck, hook)
	}
}

func (h *reentrantHooks) OnSpawn(i proc.Info)          { h.enter("OnSpawn", i.PID) }
func (h *reentrantHooks) OnExit(i proc.Info, _ string) { h.enter("OnExit", i.PID) }
func (h *reentrantHooks) OnSend(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	h.enter("OnSend", s.From, s.To)
	return md, nil
}
func (h *reentrantHooks) OnReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	h.enter("OnReceive", r.PID, r.From)
	return md, nil
}
func (h *reentrantHooks) OnDeadLetter(from, to proc.PID, _ proto.Message, _ string) {
	h.enter("OnDeadLetter", from, to)
}
func (h *reentrantHooks) OnLinkUp(proc.NodeID)          { h.enter("OnLinkUp") }
func (h *reentrantHooks) OnLinkDown(proc.NodeID, error) { h.enter("OnLinkDown") }
func (h *reentrantHooks) OnMemberUp(proc.Member)        { h.enter("OnMemberUp") }
func (h *reentrantHooks) OnMemberDown(proc.Member)      { h.enter("OnMemberDown") }

// No hook runs under the node's lock or a process's: every one may inspect
// the node, and the processes it names. It runs outside a
// synctest bubble, whose clock would not move while a hook waits on a lock.
// Guards I23.
func TestHooksRunWithNothingLocked(t *testing.T) {
	h := &reentrantHooks{ran: map[string]bool{}}
	members := &fakeMembership{events: make(chan proc.MemberEvent)}
	c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
		if name == "a" {
			cfg.Hooks, cfg.Membership = []proc.Hooks{h.hooks()}, members
		}
	})}, "a", "b")
	a, b := c.Node("a"), c.Node("b")
	h.n.Store(a)
	local, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		h.procs.Store(p.PID(), p)
		return echo(p)
	})
	if err != nil {
		t.Fatal(err)
	}
	remote := spawnEcho(t, b)
	for _, to := range []proc.Addr[*testpb.Ping]{local, remote} {
		if _, err := to.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := proc.Named[*testpb.Ping]("a", "nobody").Send(ctx(t), a, &testpb.Ping{}); err != nil {
		t.Fatal(err)
	}
	report := func(ev proc.MemberEvent) {
		t.Helper()
		select {
		case members.events <- ev:
		case <-time.After(10 * time.Second):
			t.Fatalf("the Membership's watch took no event: %+v", ev)
		}
	}
	member := proc.Member{Name: "b", Incarnation: b.ID().Incarnation}
	report(proc.MemberEvent{Member: member, Up: true})
	report(proc.MemberEvent{Member: member}) // which drops the links with b
	if err := a.Exit(ctx(t), local, "done"); err != nil {
		t.Fatal(err)
	}
	hooks := []string{"OnSpawn", "OnExit", "OnSend", "OnReceive", "OnDeadLetter", "OnLinkUp", "OnLinkDown", "OnMemberUp", "OnMemberDown"}
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(10 * time.Millisecond) {
		h.mu.Lock()
		ran, stuck := len(h.ran), slices.Clone(h.stuck)
		h.mu.Unlock()
		if len(stuck) > 0 {
			t.Fatalf("hooks run under a lock they call back into: %v", stuck)
		}
		if ran == len(hooks) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of the %d hooks ran", ran, len(hooks))
		}
	}
}

// processWide are what would reach past a node into the program: a
// listener, the environment, signals, a default of the program's or the
// runtime's. Nil is the whole package.
var processWide = map[string][]string{
	"os":                              {"Getenv", "LookupEnv", "Environ", "ExpandEnv", "Setenv", "Unsetenv", "Clearenv", "Exit"},
	"os/signal":                       nil,
	"syscall":                         {"Getenv", "Setenv", "Unsetenv", "Clearenv", "Environ", "Exit", "Kill", "Socket", "Bind", "Listen"},
	"net":                             {"Listen", "ListenPacket", "ListenTCP", "ListenUDP", "ListenUnix", "ListenUnixgram", "ListenIP", "ListenMulticastUDP", "ListenConfig", "FileListener"},
	"net/http":                        {"Handle", "HandleFunc", "ListenAndServe", "ListenAndServeTLS", "Serve", "ServeTLS", "Server", "DefaultServeMux"},
	"log":                             {"SetOutput", "SetFlags", "SetPrefix", "SetDefault"},
	"log/slog":                        {"SetDefault", "SetLogLoggerLevel"},
	"runtime":                         {"GOMAXPROCS", "LockOSThread", "SetBlockProfileRate", "SetMutexProfileFraction", "SetCPUProfileRate", "SetDefaultGOMAXPROCS"},
	"runtime/debug":                   {"SetGCPercent", "SetMaxStack", "SetMaxThreads", "SetMemoryLimit", "SetPanicOnFault", "SetTraceback", "SetCrashOutput"},
	"runtime/pprof":                   {"StartCPUProfile"},
	"flag":                            nil,
	"expvar":                          nil,
	"google.golang.org/grpc":          {"NewServer"},
	"google.golang.org/grpc/grpclog":  {"SetLoggerV2"},
	"google.golang.org/grpc/resolver": {"Register", "SetDefaultScheme"},
}

// valueOnly are the calls a package-level variable may be initialized by:
// they make a value, and do nothing else.
var valueOnly = []string{"errors.New", "fmt.Errorf", "time.Unix"}

// The package opens no listener, reads no environment and sets nothing of
// the program's: no source file of it uses what processWide lists, assigns
// another package's variable, has an init function, or initializes a
// package-level variable by a call valueOnly does not list.
// Guards I25.
func TestThePackageLeavesTheProgramAlone(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		imported := map[string]string{} // the name a file uses -> the import path
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			local := path.Base(p)
			if v, ok := strings.CutPrefix(local, "v"); ok && v != "" && strings.Trim(v, "0123456789") == "" {
				local = path.Base(path.Dir(p)) // math/rand/v2 is rand
			}
			if imp.Name != nil {
				local = imp.Name.Name
			}
			imported[local] = p
		}
		of := func(e ast.Expr) (pkg, sel string, ok bool) {
			s, isSel := e.(*ast.SelectorExpr)
			if !isSel {
				return "", "", false
			}
			x, isIdent := s.X.(*ast.Ident)
			if !isIdent {
				return "", "", false
			}
			pkg, ok = imported[x.Name]
			return pkg, s.Sel.Name, ok
		}
		for _, d := range f.Decls {
			if g, ok := d.(*ast.GenDecl); ok && g.Tok == token.VAR {
				ast.Inspect(g, func(node ast.Node) bool {
					if call, ok := node.(*ast.CallExpr); ok {
						if pkg, sel, ok := of(call.Fun); !ok || !slices.Contains(valueOnly, path.Base(pkg)+"."+sel) {
							t.Errorf("%v: a package-level variable initialized by a call valueOnly does not list", fset.Position(call.Pos()))
						}
					}
					return true
				})
			}
		}
		ast.Inspect(f, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.FuncDecl:
				if node.Recv == nil && node.Name.Name == "init" {
					t.Errorf("%v: an init function", fset.Position(node.Pos()))
				}
			case *ast.SelectorExpr:
				if pkg, sel, ok := of(node); ok {
					if names, listed := processWide[pkg]; listed && (names == nil || slices.Contains(names, sel)) {
						t.Errorf("%v: %s.%s", fset.Position(node.Pos()), pkg, sel)
					}
				}
			case *ast.AssignStmt:
				for _, lhs := range node.Lhs {
					if pkg, sel, ok := of(lhs); ok {
						t.Errorf("%v: sets %s.%s", fset.Position(lhs.Pos()), pkg, sel)
					}
				}
			}
			return true
		})
	}
}

// The dial a process's first send to a peer starts carries none of the
// process's labels while it dials, as the link it makes carries none after.
// Guards I24.
func TestADialCarriesNoLabels(t *testing.T) {
	resolving, release := make(chan struct{}, 1), make(chan struct{})
	n, err := proc.NewNode(proc.Config{
		Admit: proc.AdmitAll, Name: "a", Logger: slog.New(slog.DiscardHandler),
		Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
			resolving <- struct{}{}
			<-release
			return "", errors.New("no address")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		close(release)
		_ = n.Stop(context.Background())
	})
	if _, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		return p.SendTo(proc.Name{Node: "b", Name: "x"}, &testpb.Ping{})
	}, proc.WithLabel("sender")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-resolving:
	case <-time.After(10 * time.Second):
		t.Fatal("no dial")
	}
	unlabelledWhere(t, "proc.(*Node).finishDial")
}

// A link that fired goes with it: linking the same target again places a
// new link, which fires when the target ends. Here the first fires with
// noconnection, and the process traps exits.
// Guards I31.
func TestALinkThatFiredCanBePlacedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		target := spawnEcho(t, c.Node("b"))
		exits := make(chan *proc.Exited, 4)
		linker, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			p.SetTrapExit(true)
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.Exited != nil {
					exits <- m.Exited
				} else {
					p.Link(target)
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		link := func() {
			t.Helper()
			if err := linker.Send(t.Context(), a, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		link()
		a.Disconnect("b")
		synctest.Wait()
		if e := <-exits; e.Reason != proc.ReasonNoConnection {
			t.Fatalf("first Exited: %q", e.Reason)
		}
		link()
		if err := target.Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil { // it ends, normally
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case e := <-exits:
			if e.Reason != proc.ReasonNormal {
				t.Fatalf("second Exited: %q", e.Reason)
			}
		default:
			t.Fatal("the link placed again never fired")
		}
	})
}

// Once Demonitor returns, no Down of its monitor is received, not even one in
// the mailbox already: of a process that exited, of one that never existed,
// or of one whose node became unreachable. A monitor not taken back still
// fires.
// Guards I37.
func TestDemonitorTakesBackADownAlreadyQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		gone, err := a.Spawn(echo)
		if err != nil {
			t.Fatal(err)
		}
		far, err := c.Node("b").Spawn(echo)
		if err != nil {
			t.Fatal(err)
		}
		farther, err := c.Node("b").Spawn(echo)
		if err != nil {
			t.Fatal(err)
		}
		monitored, demonitor, got := make(chan struct{}), make(chan struct{}), make(chan []string, 1)
		w, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			back := []proc.Ref{p.Monitor(gone), p.Monitor(proc.Name{Node: "a", Name: "nobody"}), p.Monitor(far)}
			kept := []proc.Ref{p.Monitor(proc.Name{Node: "a", Name: "nobody either"}), p.Monitor(farther)}
			close(monitored)
			<-demonitor
			for _, ref := range back {
				p.Demonitor(ref)
			}
			var downs []string
			for {
				m, err := p.ReceiveTimeout(0)
				if err != nil {
					break
				}
				downs = append(downs, strconv.FormatBool(slices.Contains(kept, m.Down.Ref))+" "+m.Down.Reason)
			}
			got <- downs
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		<-monitored
		if err := gone.Send(ctx(t), a, &testpb.Ping{N: 0}); err != nil {
			t.Fatal(err)
		}
		c.Partition("a", "b")
		synctest.Wait()
		if i, _ := a.Process(w.PID()); i.Mailbox.Depth != 5 {
			t.Fatalf("%d Downs queued, want 5", i.Mailbox.Depth)
		}
		close(demonitor)
		if downs := <-got; !slices.Equal(downs, []string{"true noproc", "true noconnection"}) {
			t.Fatalf("received %q, want only the Downs kept", downs)
		}
	})
}

// Of two processes a node spawns, the one whose spawn began once the other's
// had returned has the larger ID, spawned by the node, by a process or with
// SpawnMonitor; and each is above the node's own, 0.
// Guards I44.
func TestIDsGrowInSpawnOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		first := spawnEcho(t, a)
		children := make(chan []uint64, 1)
		parent, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			child, err := p.Spawn(echo)
			if err != nil {
				return err
			}
			monitored, _, err := p.SpawnMonitor(echo)
			if err != nil {
				return err
			}
			children <- []uint64{child.PID().ID, monitored.PID().ID}
			_, err = p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		ids := append([]uint64{a.PID().ID, first.PID().ID, parent.PID().ID}, <-children...)
		ids = append(ids, spawnEcho(t, a).PID().ID)
		for i, id := range ids[1:] {
			if id <= ids[i] {
				t.Fatalf("IDs in spawn order %v, want each above the last", ids)
			}
		}
	})
}
