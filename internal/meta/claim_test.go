package meta

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/Tan90degrees/DataFlowCore/internal/model"
)

func openClaimStore(t testing.TB) (context.Context, *Store) {
	t.Helper()
	ctx := context.Background()
	s, err := Open(ctx, "sqlite:///"+filepath.Join(t.TempDir(), "metadata.sqlite"), 30, 100, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return ctx, s
}

func TestPulseReplaysClaimAfterFreshClaimsStop(t *testing.T) {
	ctx, s := openClaimStore(t)
	register := func(id string) {
		t.Helper()
		if err := s.Register(ctx, model.Registration{Session: id, Name: id, Pool: "default", Version: model.RuntimeVersion, Slots: 1, CPU: 1, Memory: 256}); err != nil {
			t.Fatal(err)
		}
	}
	register("owner")
	register("other")
	spec, err := model.Parse([]byte(`{"input_path":"/bench.txt","steps":[{"id":"index","callable":"builtin:read_text"}]}`), false)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"first", "second"} {
		if _, err = s.Submit(ctx, spec, key, ""); err != nil {
			t.Fatal(err)
		}
	}
	original, err := s.Pulse(ctx, Pulse{Session: "owner", Claims: []string{"original", "full"}})
	if err != nil {
		t.Fatal(err)
	}
	a := original.Claims[0].Assignment
	if a == nil || original.Claims[1].Assignment != nil {
		t.Fatalf("capacity violated: %+v", original)
	}
	if _, err = s.Drain(ctx, "owner"); err != nil {
		t.Fatal(err)
	}
	replay, err := s.Pulse(ctx, Pulse{Session: "owner", Claims: []string{"fresh", "original"}})
	if err != nil {
		t.Fatal(err)
	}
	replayed := replay.Claims[1].Assignment
	if !replay.Draining || replay.Claims[0].Assignment != nil || replayed == nil || replayed.Attempt != a.Attempt || replayed.Token != a.Token {
		t.Fatalf("replay did not survive a negative fresh claim: %+v", replay)
	}
	other, err := s.Pulse(ctx, Pulse{Session: "other", Claims: []string{"original", "second"}})
	if err != nil {
		t.Fatal(err)
	}
	if other.Claims[0].Status != 409 || other.Claims[1].Assignment == nil || other.Claims[1].Assignment.Task == a.Task {
		t.Fatalf("foreign replay changed allocation: %+v", other)
	}
}

func BenchmarkIdlePulse(b *testing.B) {
	for _, count := range []int{1, 32} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			ctx, s := openClaimStore(b)
			if err := s.Register(ctx, model.Registration{Session: "worker", Name: "worker", Pool: "default", Version: model.RuntimeVersion, Slots: count, CPU: 4, Memory: 1536}); err != nil {
				b.Fatal(err)
			}
			request := Pulse{Session: "worker", Claims: make([]string, count)}
			for i := range request.Claims {
				request.Claims[i] = fmt.Sprint(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := s.Pulse(ctx, request); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
