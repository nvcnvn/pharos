package sched

import (
	"context"
	"errors"
	"io"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/nvcnvn/pharos/internal/engine"
	"github.com/nvcnvn/pharos/internal/fakeengine"
	"github.com/nvcnvn/pharos/internal/policy"
	"github.com/nvcnvn/pharos/internal/prefix"
	"github.com/nvcnvn/pharos/internal/state"
)

type clock struct{ now time.Time }

func (c *clock) Now() time.Time { return c.now }

type env struct {
	c  *clock
	st *state.State
	px *prefix.Index
	s  *Sched
}

func setup(t *testing.T, specs ...state.BackendSpec) *env {
	t.Helper()
	c := &clock{time.Unix(1_790_000_000, 0)}
	st := state.New(specs, state.Options{Now: c.Now})
	px := prefix.New(1000)
	s := New(st, px, Config{Policy: policy.Defaults})
	s.seed = func() uint64 { return 1 }
	st.ScrapeAll(context.Background())
	return &env{c, st, px, s}
}

// round steps the clock one fast interval and scrapes.
func (e *env) round() {
	e.c.now = e.c.now.Add(time.Second)
	e.st.ScrapeAll(context.Background())
	e.s.Kick()
}

func vllm(t *testing.T, slots int) *fakeengine.Engine {
	e := fakeengine.New(fakeengine.Config{Kind: engine.VLLM, Models: []fakeengine.Model{{Name: "m"}}, Slots: slots})
	t.Cleanup(e.Close)
	return e
}

// eventually waits for cond without sleeping, failing after 5 s.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		runtime.Gosched()
	}
}

type grant struct {
	name string
	l    *Lease
	err  error
}

// acquire starts Acquire in the background and waits until it is queued or granted.
func (e *env) acquire(t *testing.T, ctx context.Context, key, name string, r Request, out chan<- grant) {
	t.Helper()
	before := e.s.Waiting()
	started := make(chan struct{})
	go func() {
		close(started)
		l, err := e.s.Acquire(ctx, key, r)
		out <- grant{name, l, err}
	}()
	<-started
	eventually(t, name+" queued or granted", func() bool { return e.s.Waiting() > before || len(out) > 0 })
}

func TestRaceForTheLastSlot(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	grants := make(chan grant, 10)
	for range 10 {
		go func() {
			l, err := e.s.Acquire(ctx, "k", Request{Model: "m"})
			grants <- grant{"", l, err}
		}()
	}
	eventually(t, "9 waiting", func() bool { return e.s.Waiting() == 9 })
	eventually(t, "1 granted", func() bool { return len(grants) == 1 })
	(<-grants).l.Release(Feedback{OK: true})
	if g := <-grants; g.l == nil {
		t.Fatalf("released slot not handed on: %v", g.err)
	}
	if e.s.Waiting() != 8 {
		t.Errorf("waiting %d, want 8", e.s.Waiting())
	}
	cancel()
	eventually(t, "cancelled waiters gone", func() bool { return e.s.Waiting() == 0 })
}

func TestFairQueueRoundRobinAcrossKeys(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 1})
	ctx := context.Background()
	hold, err := e.s.Acquire(ctx, "x", Request{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	grants := make(chan grant, 4)
	// Key a queues three requests before key b queues one.
	for _, name := range []string{"a1", "a2", "a3", "b1"} {
		e.acquire(t, ctx, name[:1], name, Request{Model: "m"}, grants)
	}
	hold.Release(Feedback{OK: true})
	var order []string
	for range 4 {
		g := <-grants
		order = append(order, g.name)
		g.l.Release(Feedback{OK: true})
	}
	if got := strings.Join(order, " "); got != "a1 b1 a2 a3" {
		t.Errorf("grant order %s, want a1 b1 a2 a3", got)
	}
}

// A retry already waited its turn once; an engine that refused it at once
// (llama.cpp without --jinja, to every request with tools) must not send it to
// the back of the queue.
func TestARetryGoesFirstInItsKey(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 1})
	ctx := context.Background()
	hold, err := e.s.Acquire(ctx, "x", Request{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	grants := make(chan grant, 3)
	e.acquire(t, ctx, "a", "a1", Request{Model: "m"}, grants)
	e.acquire(t, ctx, "a", "a2", Request{Model: "m"}, grants)
	e.acquire(t, ctx, "a", "retry", Request{Model: "m", Avoid: []uint16{999}}, grants)
	hold.Release(Feedback{OK: true})
	var order []string
	for range 3 {
		g := <-grants
		order = append(order, g.name)
		g.l.Release(Feedback{OK: true})
	}
	if got := strings.Join(order, " "); got != "retry a1 a2" {
		t.Errorf("grant order %s, want retry a1 a2", got)
	}
}

// A key's weight is how many grants it gets per round-robin pass.
func TestFairQueueWeights(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 1})
	ctx := context.Background()
	hold, err := e.s.Acquire(ctx, "x", Request{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	grants := make(chan grant, 6)
	for _, name := range []string{"a1", "a2", "a3", "a4", "b1", "b2"} {
		weight := map[byte]int{'a': 2, 'b': 1}[name[0]]
		e.acquire(t, ctx, name[:1], name, Request{Model: "m", Weight: weight}, grants)
	}
	hold.Release(Feedback{OK: true})
	var order []string
	for range 6 {
		g := <-grants
		order = append(order, g.name)
		g.l.Release(Feedback{OK: true})
	}
	if got := strings.Join(order, " "); got != "a1 a2 b1 a3 a4 b2" {
		t.Errorf("grant order %s, want a1 a2 b1 a3 a4 b2", got)
	}
}

func TestLeaseAccounting(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 1})
	ctx := context.Background()

	t.Run("cancelled_waiter_leaves_the_queue", func(t *testing.T) {
		hold, _ := e.s.Acquire(ctx, "k", Request{Model: "m"})
		cctx, cancel := context.WithCancel(ctx)
		grants := make(chan grant, 1)
		e.acquire(t, cctx, "k", "w", Request{Model: "m"}, grants)
		cancel()
		if g := <-grants; !errors.Is(g.err, context.Canceled) || e.s.Waiting() != 0 {
			t.Errorf("got %v, waiting %d", g.err, e.s.Waiting())
		}
		hold.Release(Feedback{})
	})
	t.Run("double_release_frees_one_slot", func(t *testing.T) {
		l, _ := e.s.Acquire(ctx, "k", Request{Model: "m"})
		l.Release(Feedback{OK: true})
		l.Release(Feedback{OK: true})
		first, _ := e.s.Acquire(ctx, "k", Request{Model: "m"})
		cctx, cancel := context.WithCancel(ctx)
		grants := make(chan grant, 1)
		e.acquire(t, cctx, "k", "second", Request{Model: "m"}, grants)
		if len(grants) != 0 {
			t.Error("two leases on one slot: inflight went negative")
		}
		cancel()
		<-grants
		first.Release(Feedback{})
	})
	t.Run("queue_is_bounded", func(t *testing.T) {
		s := New(e.st, e.px, Config{Policy: policy.Defaults, MaxQueue: 1})
		hold, _ := s.Acquire(ctx, "k", Request{Model: "m"})
		defer hold.Release(Feedback{})
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go s.Acquire(cctx, "k", Request{Model: "m"})
		eventually(t, "one waiting", func() bool { return s.Waiting() == 1 })
		if _, err := s.Acquire(ctx, "k", Request{Model: "m"}); !errors.Is(err, ErrQueueFull) {
			t.Errorf("got %v", err)
		}
	})
}

func TestNoTarget(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 2).URL()})
	ctx := context.Background()
	if _, err := e.s.Acquire(ctx, "k", Request{Model: "nope"}); !errors.Is(err, ErrUnknownModel) {
		t.Errorf("unknown model: %v", err)
	}
	if _, err := e.s.Acquire(ctx, "k", Request{Model: "m", Kind: engine.Ollama}); !errors.Is(err, ErrUnavailable) {
		t.Errorf("native Ollama API on a vLLM backend: %v", err)
	}
	if e.s.Waiting() != 0 {
		t.Error("failed requests left waiters")
	}
}

// chat sends a request straight to the engine, as a client that bypasses Pharos.
func chat(url, model string) error {
	resp, err := http.Post(url+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"`+model+`","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

func TestOccupancyCountsClientsThatBypassPharos(t *testing.T) {
	cases := []struct {
		name            string
		engineSlots     int // the engine's own
		capacity        int // what Pharos is told
		running, queued int // what the bypassing clients cause
	}{
		// Pharos has nothing in flight, but the engine runs 2 of 2.
		{"engine_running_fills_capacity", 4, 2, 2, 0},
		// Capacity says 4, but the engine queues: it is full, whatever the config says.
		{"engine_waiting_means_full", 1, 4, 1, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fake := vllm(t, c.engineSlots)
			e := setup(t, state.BackendSpec{URL: fake.URL(), Capacity: c.capacity})
			release := fake.Hold()
			n := c.running + c.queued
			done := make(chan error, n)
			for range n {
				go func() { done <- chat(fake.URL(), "m") }()
			}
			if err := fake.WaitFor(func(f fakeengine.Counters) bool { return f.Running == c.running && f.Waiting == c.queued }, 5*time.Second); err != nil {
				t.Fatal(err)
			}
			e.round()
			grants := make(chan grant, 1)
			e.acquire(t, context.Background(), "k", "w", Request{Model: "m"}, grants)
			if len(grants) != 0 {
				t.Fatalf("granted a slot while the engine reports %d running, %d waiting", c.running, c.queued)
			}
			release()
			for range n {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			e.round() // the scrape sees the engine idle; the kick serves the queue
			g := <-grants
			if g.l == nil {
				t.Fatal(g.err)
			}
			g.l.Release(Feedback{OK: true})
		})
	}
}

func TestUnknownCapacityFallsBackToTwo(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 8).URL()}) // vLLM doesn't report capacity; none configured
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	grants := make(chan grant, 3)
	for _, n := range []string{"1", "2", "3"} {
		e.acquire(t, ctx, "k", n, Request{Model: "m"}, grants)
	}
	if len(grants) != 2 || e.s.Waiting() != 1 {
		t.Errorf("granted %d, waiting %d; want 2 and 1", len(grants), e.s.Waiting())
	}
}

func TestNeverEvictABusyModel(t *testing.T) {
	fake := fakeengine.New(fakeengine.Config{Kind: engine.Ollama, Models: []fakeengine.Model{{Name: "a", SizeBytes: 1 << 30}, {Name: "b", SizeBytes: 1 << 30}}})
	defer fake.Close()
	// Room for one model at a time.
	e := setup(t, state.BackendSpec{URL: fake.URL(), MemoryBytes: 3 << 29})
	if err := chat(fake.URL(), "a"); err != nil { // load a
		t.Fatal(err)
	}
	for range 5 {
		e.round() // up to the full round that reads /api/ps
	}
	ctx := context.Background()
	la, err := e.s.Acquire(ctx, "k", Request{Model: "a"})
	if err != nil || la.Cold {
		t.Fatalf("a: %v, cold %v", err, la != nil && la.Cold)
	}
	grants := make(chan grant, 1)
	e.acquire(t, ctx, "k", "b", Request{Model: "b"}, grants)
	if len(grants) != 0 {
		t.Fatal("b was dispatched cold while loading it would evict a, which has a request in flight")
	}
	la.Release(Feedback{OK: true})
	g := <-grants
	if g.l == nil || !g.l.Cold {
		t.Fatalf("b after a finished: %+v", g)
	}
	g.l.Release(Feedback{})
}

func TestPrefixAffinityAndCorrection(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 2).URL()}, state.BackendSpec{URL: vllm(t, 2).URL()})
	ctx := context.Background()
	system := []byte("system\x00" + strings.Repeat("a long shared system prompt. ", 400)) // ~3000 tokens
	turn1 := prefix.Chain("m", nil, [][]byte{system, []byte("user\x00q1")})
	turn2 := prefix.Chain("m", nil, [][]byte{system, []byte("user\x00q1"), []byte("assistant\x00a1"), []byte("user\x00q2")})
	req := func(c []prefix.Link) Request {
		return Request{Model: "m", Chain: c, PromptTokens: c[len(c)-1].Bytes / bytesPerToken}
	}

	l1, err := e.s.Acquire(ctx, "k", req(turn1))
	if err != nil {
		t.Fatal(err)
	}
	if l1.PrefixSource != "" {
		t.Errorf("turn 1 had no prediction, yet its source is %q", l1.PrefixSource)
	}
	l1.Release(Feedback{OK: true})
	for seed := range uint64(20) { // whatever the tie-break says
		e.s.seed = func() uint64 { return seed }
		l2, err := e.s.Acquire(ctx, "k", req(turn2))
		if err != nil {
			t.Fatal(err)
		}
		if l2.Target != l1.Target {
			t.Fatalf("turn 2 went to %s, turn 1 to %s: %s", l2.Target.Key, l1.Target.Key, l2.Reason)
		}
		if l2.PrefixSource != "local" {
			t.Fatalf("turn 2 predicted from this instance's record, source %q", l2.PrefixSource)
		}
		l2.Release(Feedback{OK: true})
	}

	// The engine reports it had nothing cached: forget the target for this prefix.
	l3, _ := e.s.Acquire(ctx, "k", req(turn2))
	l3.Release(Feedback{OK: true, Usage: engine.Usage{PromptTokens: engine.Opt[int]{V: 3000, OK: true}, CachedTokens: engine.Opt[int]{V: 0, OK: true}}})
	if got := e.px.Lookup(turn2, func(uint16) uint32 { return l1.Target.Gen() }); got[l1.Target.ID].Bytes != 0 {
		t.Errorf("wrong prediction kept: %v", got)
	}
}

// An engine holds a prompt for another request only once the request that
// brought it ends: it caches per slot. A request sharing a 4k-token prefix
// sent while the first still prefilled, or decoded, prefilled it in full
// beside it (llama.cpp b6890 --parallel 2: cache_n 0; Ollama 0.32.15 native
// chat: 4.2 s of prompt eval, then 0.05 s once the first ended; Qwen2.5-3B,
// Metal, 2026-10-01). So no hit is predicted until then, and none after a
// failure.
func TestAPrefixIsPredictedOnceItsRequestEnds(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 4})
	ctx := context.Background()
	chain := prefix.Chain("m", nil, [][]byte{[]byte("system\x00" + strings.Repeat("a long shared system prompt. ", 400)), []byte("user\x00q")})
	req := Request{Model: "m", Chain: chain, PromptTokens: chain[len(chain)-1].Bytes / bytesPerToken}

	failed, _ := e.s.Acquire(ctx, "k", req)
	failed.Release(Feedback{})
	first, _ := e.s.Acquire(ctx, "k", req)
	beside, _ := e.s.Acquire(ctx, "k", req)
	first.Release(Feedback{OK: true})
	after, _ := e.s.Acquire(ctx, "k", req)
	for _, l := range []*Lease{beside, after} {
		l.Release(Feedback{})
	}
	if first.PrefixSource != "" {
		t.Errorf("predicted a hit from a request that failed, source %q", first.PrefixSource)
	}
	if beside.PrefixSource != "" {
		t.Errorf("predicted a hit beside the request still serving the prefix, source %q", beside.PrefixSource)
	}
	if after.PrefixSource != "local" {
		t.Errorf("no prediction once the request ended, source %q", after.PrefixSource)
	}
}

// An engine that refuses a request (an error status before any byte, e.g.
// llama.cpp without --jinja given tools) isn't predicted to hold its prompt
// any more, even where an earlier request recorded it: a record that each
// retry refreshed would keep the refusing engine first in line.
func TestRefusalForgetsThePrompt(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 2).URL()})
	ctx := context.Background()
	chain := prefix.Chain("m", nil, [][]byte{[]byte("system\x00" + strings.Repeat("a long shared system prompt. ", 400)), []byte("user\x00q")})
	l1, _ := e.s.Acquire(ctx, "k", Request{Model: "m", Chain: chain})
	l1.Release(Feedback{OK: true})
	l2, _ := e.s.Acquire(ctx, "k", Request{Model: "m", Chain: chain})
	l2.Release(Feedback{Refused: true})
	if got := e.px.Lookup(chain, func(uint16) uint32 { return l1.Target.Gen() })[l1.Target.ID].Bytes; got != 0 {
		t.Errorf("after the refusal the target is still predicted to hold %d bytes", got)
	}
}

func TestPeerRequestsCountInOccupancy(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 1})
	ctx := context.Background()
	key := e.st.Targets("m")[0].Key
	busy := Gauges{Inflight: map[string]int{key: 1}}

	t.Run("a_peers_request_takes_the_slot_until_it_reports_it_done", func(t *testing.T) {
		e.s.Merge(1, busy)
		grants := make(chan grant, 1)
		e.acquire(t, ctx, "k", "w", Request{Model: "m"}, grants)
		if len(grants) != 0 {
			t.Fatal("granted the slot a peer holds")
		}
		e.s.Merge(1, Gauges{})
		g := <-grants
		if g.l == nil {
			t.Fatal(g.err)
		}
		g.l.Release(Feedback{})
	})
	t.Run("a_silent_peer_stops_counting_after_2s", func(t *testing.T) {
		e.s.Merge(2, busy)
		grants := make(chan grant, 1)
		e.acquire(t, ctx, "k", "w", Request{Model: "m"}, grants)
		e.c.now = e.c.now.Add(2 * time.Second)
		e.s.Kick()
		if len(grants) != 0 {
			t.Fatal("dropped a peer at exactly 2 s")
		}
		e.round() // +1 s
		if g := <-grants; g.l == nil {
			t.Fatal(g.err)
		} else {
			g.l.Release(Feedback{})
		}
	})
	t.Run("a_leaving_peer_is_forgotten_at_once", func(t *testing.T) {
		e.s.Merge(3, busy)
		grants := make(chan grant, 1)
		e.acquire(t, ctx, "k", "w", Request{Model: "m"}, grants)
		e.s.Forget(3)
		if g := <-grants; g.l == nil {
			t.Fatal(g.err)
		} else {
			g.l.Release(Feedback{})
		}
	})
	t.Run("export_names_targets_by_key", func(t *testing.T) {
		l, _ := e.s.Acquire(ctx, "k", Request{Model: "m"})
		defer l.Release(Feedback{})
		if g := e.s.Export(); g.Inflight[key] != 1 || len(g.Inflight) != 1 {
			t.Errorf("export %+v", g)
		}
	})
	t.Run("cluster_inflight_adds_fresh_peer_reports_only", func(t *testing.T) {
		l, _ := e.s.Acquire(ctx, "k", Request{Model: "m"})
		defer l.Release(Feedback{})
		e.s.Merge(4, Gauges{Inflight: map[string]int{key: 2, "http://elsewhere m": 1}})
		if got := e.s.ClusterInflight(); got[key] != 3 || got["http://elsewhere m"] != 1 {
			t.Errorf("with a fresh peer: %v", got)
		}
		if got := e.s.Export(); got.Inflight[key] != 1 {
			t.Errorf("export must stay this instance's own: %v", got.Inflight)
		}
		e.c.now = e.c.now.Add(3 * time.Second)
		if got := e.s.ClusterInflight(); got[key] != 1 || len(got) != 1 {
			t.Errorf("a silent peer still counted: %v", got)
		}
	})
}

// A lease says whether its request waited in the queue, and why the policy
// picked its target.
func TestLeaseSaysWhetherItQueued(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 1})
	ctx := context.Background()
	first, err := e.s.Acquire(ctx, "k", Request{Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if first.Queued || first.Why != "only_choice" {
		t.Errorf("first: queued %v, why %q", first.Queued, first.Why)
	}
	grants := make(chan grant, 1)
	e.acquire(t, ctx, "k", "second", Request{Model: "m"}, grants)
	first.Release(Feedback{})
	if g := <-grants; g.err != nil || !g.l.Queued {
		t.Errorf("second: %v, queued %v", g.err, g.l != nil && g.l.Queued)
	} else {
		g.l.Release(Feedback{})
	}
}

// Release reports how the prefix index's prediction compared with the cached
// tokens the engine reported. A wrong prediction is also the one it corrects.
func TestReleaseReportsPrefixOutcome(t *testing.T) {
	e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL()})
	ctx := context.Background()
	system := []byte("system\x00" + strings.Repeat("a long shared system prompt. ", 400)) // ~3000 tokens
	chain := prefix.Chain("m", nil, [][]byte{system, []byte("user\x00q")})
	other := prefix.Chain("m", nil, [][]byte{[]byte("user\x00unrelated")})
	req := func(c []prefix.Link) Request {
		return Request{Model: "m", Chain: c, PromptTokens: c[len(c)-1].Bytes / bytesPerToken}
	}
	cached := func(n int) Feedback {
		return Feedback{OK: true, Usage: engine.Usage{PromptTokens: engine.Opt[int]{V: 3000, OK: true}, CachedTokens: engine.Opt[int]{V: n, OK: n >= 0}}}
	}
	warm, _ := e.s.Acquire(ctx, "k", req(chain))
	warm.Release(Feedback{OK: true}) // the index now predicts ~3000 cached tokens for chain

	for _, tc := range []struct {
		name  string
		chain []prefix.Link
		fb    Feedback
		want  string
	}{
		{"failed_request_has_no_outcome", chain, Feedback{}, ""},
		{"unreported_cache_is_unknown", chain, cached(-1), "unknown"},
		{"predicted_and_cached_is_a_hit", chain, cached(2900), "predicted_hit"},
		{"not_predicted_not_cached_is_a_miss", other, cached(0), "miss"},
		{"cached_but_not_predicted", other, cached(500), "unpredicted_hit"},
		{"predicted_but_far_less_cached_is_wrong", chain, cached(100), "wrong_prediction"}, // last: it removes the entry
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := e.s.Acquire(ctx, "k", req(tc.chain))
			if err != nil {
				t.Fatal(err)
			}
			if got := l.Release(tc.fb); got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// A burst on two hosts where the model is cold (Ollama with 2 slots each):
// the first request starts a load, and the rest wait behind it rather than
// loading the model a second time (reload thrash, STRATEGY §1). Once the load
// is done, a reply newer than the last residency scrape keeps the host warm
// until the scrape catches up.
func TestAColdBurstLoadsTheModelOnce(t *testing.T) {
	var specs []state.BackendSpec
	for range 2 {
		f := fakeengine.New(fakeengine.Config{Kind: engine.Ollama, Models: []fakeengine.Model{{Name: "m", SizeBytes: 1 << 30}}})
		t.Cleanup(f.Close)
		specs = append(specs, state.BackendSpec{URL: f.URL(), Capacity: 2})
	}
	loaded := engine.Usage{LoadSec: engine.Opt[float64]{V: 0.55, OK: true}}
	for seed := range uint64(20) { // either host may take the first request
		e := setup(t, specs...)
		e.s.seed = func() uint64 { return seed }
		ctx := context.Background()
		first, err := e.s.Acquire(ctx, "k", Request{Model: "m"})
		if err != nil || !first.Cold {
			t.Fatalf("first: %v, cold %v", err, first != nil && first.Cold)
		}
		second, err := e.s.Acquire(ctx, "k", Request{Model: "m"})
		if err != nil || second.Target != first.Target || !strings.Contains(second.Reason, "loading") {
			t.Fatalf("seed %d: second went to %v (%v), want %s, joining its load", seed, second, err, first.Target.Key)
		}
		// Both slots taken: waiting for one (2.5 s at the 5 s default per
		// request) beats a 10 s load on the other host.
		grants := make(chan grant, 2)
		e.acquire(t, ctx, "k", "third", Request{Model: "m"}, grants)
		e.acquire(t, ctx, "k", "fourth", Request{Model: "m"}, grants)
		if len(grants) != 0 {
			t.Fatalf("seed %d: %+v was dispatched instead of waiting behind the load", seed, <-grants)
		}
		e.c.now = e.c.now.Add(600 * time.Millisecond) // the load takes a while; no scrape round yet
		// The first free slot goes to the third, on the host that is warm now.
		// The fourth is up to the cost model: this test never measured a
		// request, so the 5 s default makes a 0.55 s load elsewhere cheaper.
		first.Release(Feedback{OK: true, Usage: loaded})
		second.Release(Feedback{OK: true, Usage: loaded})
		for range 2 {
			g := <-grants
			if g.name == "third" && (g.l == nil || g.l.Target != first.Target || g.l.Cold) {
				t.Fatalf("seed %d: third after the load: %+v, want warm on %s", seed, g.l, first.Target.Key)
			}
			g.l.Release(Feedback{})
		}
	}
}

// A slot can be free while the engine still works through another prompt, and a
// new request waits for it (llama.cpp v1.2.0, spike 2026-12-24).
func TestPromptsBeingPrefilledCountAsWait(t *testing.T) {
	ctx := context.Background()
	const long, short = 2000, 100 // 10 s and 0.5 s at the default 5 ms per token
	acquire := func(t *testing.T, e *env, r Request) *Lease {
		t.Helper()
		l, err := e.s.Acquire(ctx, "k", r)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	backlog := func(e *env, l *Lease) float64 { return e.s.Export().Backlog[l.Target.Key] }
	two := func(t *testing.T) *env {
		return setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 4}, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 4})
	}

	t.Run("a_short_request_avoids_the_target_and_returns_after_the_first_byte", func(t *testing.T) {
		e := two(t)
		busy := acquire(t, e, Request{Model: "m", PromptTokens: long})
		// From the second on, utilization alone would send them back.
		for range 3 {
			l := acquire(t, e, Request{Model: "m", PromptTokens: short})
			if l.Target == busy.Target {
				t.Fatalf("sent behind the long prompt: %s", l.Reason)
			}
			l.FirstByte()
		}
		busy.FirstByte()
		if b := backlog(e, busy); b != 0 {
			t.Errorf("%v s left after the first byte", b)
		}
		if l := acquire(t, e, Request{Model: "m", PromptTokens: short}); l.Target != busy.Target {
			t.Errorf("not sent to the less loaded target once its prefill was over: %s", l.Reason)
		}
	})
	one := func(t *testing.T) (*env, *Lease, *Lease) {
		e := setup(t, state.BackendSpec{URL: vllm(t, 4).URL(), Capacity: 4})
		return e, acquire(t, e, Request{Model: "m", PromptTokens: long}), acquire(t, e, Request{Model: "m", PromptTokens: long})
	}
	t.Run("time_works_off_the_prompts_in_order", func(t *testing.T) {
		e, first, second := one(t) // 20 s
		e.c.now = e.c.now.Add(4 * time.Second)
		if b := backlog(e, first); b != 16 {
			t.Errorf("after 4 s: %v s, want 16", b)
		}
		first.FirstByte() // faster than estimated: the second hasn't started
		if b := backlog(e, second); b != 10 {
			t.Errorf("after the first prompt: %v s, want the second's 10", b)
		}
	})
	t.Run("a_stalled_engine_does_not_keep_its_backlog", func(t *testing.T) {
		e, first, _ := one(t)
		e.c.now = e.c.now.Add(time.Minute)
		if b := backlog(e, first); b != 0 {
			t.Errorf("%v s left after a minute", b)
		}
	})
	t.Run("a_request_that_ends_without_a_byte_leaves_nothing", func(t *testing.T) {
		e, first, second := one(t)
		first.Release(Feedback{})
		second.Release(Feedback{})
		first.FirstByte() // late: must do nothing
		if b := e.s.Export().Backlog; len(b) != 0 || len(e.s.prefills) != 0 {
			t.Errorf("left: %v", b)
		}
	})
	t.Run("a_peers_backlog_counts_and_runs_down", func(t *testing.T) {
		e := two(t)
		ts := e.st.Targets("m")
		e.s.Merge(1, Gauges{Backlog: map[string]float64{ts[0].Key: 1.5}, Inflight: map[string]int{ts[1].Key: 1}})
		l := acquire(t, e, Request{Model: "m", PromptTokens: short})
		if l.Target.Key != ts[1].Key {
			t.Errorf("sent behind a peer's prompt: %s", l.Reason)
		}
		l.Release(Feedback{})
		e.c.now = e.c.now.Add(1500 * time.Millisecond) // the report still counts, its backlog is over
		if l := acquire(t, e, Request{Model: "m", PromptTokens: short}); l.Target.Key != ts[0].Key {
			t.Errorf("a peer's backlog didn't run down: %s", l.Reason)
		}
	})
}
