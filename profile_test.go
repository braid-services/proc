package proc_test

import (
	"cmp"
	"context"
	"maps"
	"regexp"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// goroutines reads a goroutine profile as records of how many goroutines
// share a stack and labels, the labels as the profile prints them.
func goroutines(t *testing.T) []goroutineRecord {
	t.Helper()
	var b strings.Builder
	if err := pprof.Lookup("goroutine").WriteTo(&b, 1); err != nil {
		t.Fatal(err)
	}
	head := regexp.MustCompile(`(?m)^(\d+) @`) // the first block opens with the profile's total
	var out []goroutineRecord
	for block := range strings.SplitSeq(b.String(), "\n\n") {
		m := head.FindStringSubmatch(block)
		if m == nil {
			continue
		}
		r := goroutineRecord{stack: block}
		r.count, _ = strconv.Atoi(m[1])
		for line := range strings.SplitSeq(block, "\n") {
			if labels, ok := strings.CutPrefix(line, "# labels: "); ok {
				r.labels = labels
			}
		}
		out = append(out, r)
	}
	return out
}

type goroutineRecord struct {
	count         int
	labels, stack string
}

// A process's goroutine and the goroutines it starts carry its pprof labels,
// which pprof.Do over its Context adds to; the link its first send to a peer
// dials carries none.
// Guards I24.
func TestProfileLabels(t *testing.T) {
	c := proctest.New(t, "a", "b")
	a := c.Node("a")
	sink, err := c.Node("b").Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for {
			if _, err := p.Receive(); err != nil {
				return err
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	defer close(release)
	ready := make(chan map[string]string, 1)
	addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		if err := sink.Send(p.Context(), p, &testpb.Ping{}); err != nil {
			return err
		}
		started := make(chan struct{})
		go func() {
			close(started)
			<-release
		}()
		<-started
		seen := map[string]string{}
		pprof.Do(p.Context(), pprof.Labels("handler", "ping"), func(ctx context.Context) {
			for _, k := range []string{proc.ProfileLabel, proc.ProfilePID, proc.ProfileName, "handler"} {
				seen[k], _ = pprof.Label(ctx, k)
			}
		})
		ready <- seen
		<-release
		return nil
	}, proc.WithName("labelled"), proc.WithLabel("worker"))
	if err != nil {
		t.Fatal(err)
	}
	pid := addr.PID().String()
	want := map[string]string{
		proc.ProfileLabel: "worker", proc.ProfilePID: pid, proc.ProfileName: "labelled", "handler": "ping",
	}
	if seen := <-ready; !maps.Equal(seen, want) {
		t.Fatalf("labels under pprof.Do: %v, want %v", seen, want)
	}

	// The process, and the goroutine it started.
	own, started := false, false
	for _, r := range goroutines(t) {
		if !strings.Contains(r.stack, "TestProfileLabels.func") {
			continue
		}
		mine := strings.Contains(r.labels, `"`+proc.ProfilePID+`":"`+pid+`"`) &&
			strings.Contains(r.labels, `"`+proc.ProfileName+`":"labelled"`) &&
			strings.Contains(r.labels, `"`+proc.ProfileLabel+`":"worker"`)
		if strings.Contains(r.stack, "proc.(*proc).run") {
			own = own || mine
		} else {
			started = started || mine
		}
	}
	if !own || !started {
		t.Fatalf("labelled: the process %v, the goroutine it started %v", own, started)
	}
	// The link the send dialed: its writer and the goroutine that reads it.
	var writer, reader []goroutineRecord
	eventually(t, "the link's goroutines in a profile", func() bool {
		writer, reader = nil, nil
		for _, r := range goroutines(t) {
			switch {
			case strings.Contains(r.stack, "proc.(*outLink).writeLoop"):
				writer = append(writer, r)
			case strings.Contains(r.stack, "proc.(*outLink).start.func"):
				reader = append(reader, r)
			}
		}
		return writer != nil && reader != nil
	})
	for _, r := range append(writer, reader...) {
		if strings.Contains(r.labels, `"proc.`) {
			t.Errorf("a link's goroutine has labels %s:\n%s", r.labels, r.stack)
		}
	}
}

// unlabelledWhere fails t unless the goroutines whose stacks hold frame
// carry no proc labels, and there is one.
func unlabelledWhere(t *testing.T, frame string) {
	t.Helper()
	found := false
	for _, r := range goroutines(t) {
		if strings.Contains(r.stack, frame) {
			found = true
			if strings.Contains(r.labels, `"proc.`) {
				t.Errorf("labels %s:\n%s", r.labels, r.stack)
			}
		}
	}
	if !found {
		t.Fatalf("no goroutine in %s", frame)
	}
}

// An unnamed process's goroutine carries no name label; a named one's does.
func TestOnlyANamedProcessHasANameLabel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		for name, opts := range map[string][]proc.SpawnOption{"": nil, "x": {proc.WithName("x")}} {
			label := make(chan string, 1)
			if _, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
				v, ok := pprof.Label(p.Context(), proc.ProfileName)
				if !ok {
					v = "none"
				}
				label <- v
				return nil
			}, opts...); err != nil {
				t.Fatal(err)
			}
			if got, want := <-label, cmp.Or(name, "none"); got != want {
				t.Fatalf("name label %q, want %q", got, want)
			}
		}
	})
}
