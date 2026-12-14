package store

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"rowsvc/internal/db/fakedb"
	"rowsvc/internal/schema"
)

// newTestStore returns a Store of the items table on d; change, if given, adjusts its config first.
func newTestStore(t *testing.T, d *fakedb.DB, change ...func(*Config)) *Store {
	t.Helper()
	sch, err := schema.New("items", []schema.Column{
		{Name: "id", Type: schema.Int8}, {Name: "name", Type: schema.Text}, {Name: "score", Type: schema.Int8},
	}, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig()
	cfg.NumShards = 4
	for _, c := range change {
		c(&cfg)
	}
	own, err := TakeOver(context.WithValue(context.Background(), startupKey{}, true), d)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(sch, d, own, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Violation(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func key(t *testing.T, s *Store, id int64) schema.Key {
	t.Helper()
	k, err := s.schema.EncodeKey([]any{id})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func testRow(k schema.Key, id int64) *schema.Row {
	return &schema.Row{Key: k, Gen: id + 100, Ver: 3, Vals: []any{id, "a", int64(10)}}
}

func TestGetLoadsOnceThenServesFromMemory(t *testing.T) {
	d := fakedb.New()
	s := newTestStore(t, d)
	k := key(t, s, 1)
	d.Put(testRow(k, 1))
	r1, err := s.Get(context.Background(), k)
	if err != nil || !reflect.DeepEqual(r1, testRow(k, 1)) {
		t.Fatalf("Get = %+v, %v; want %+v", r1, err, testRow(k, 1))
	}
	r2, err := s.Get(context.Background(), k)
	if err != nil || r2 != r1 {
		t.Fatalf("second Get = %p, %v; want the same snapshot %p", r2, err, r1)
	}
	if n := d.Selects(); n != 1 {
		t.Fatalf("Selects = %d, want 1", n)
	}
}

func TestGetMissingIsNegativelyCached(t *testing.T) {
	d := fakedb.New()
	s := newTestStore(t, d)
	k := key(t, s, 1)
	for range 2 {
		if _, err := s.Get(context.Background(), k); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	}
	if n := d.Selects(); n != 1 {
		t.Fatalf("Selects = %d, want 1", n)
	}
}

func TestGetOrCreateOneEntryPerKey(t *testing.T) { // I1
	s := newTestStore(t, fakedb.New())
	k := key(t, s, 1)
	got := make([]*entry, 64)
	var wg sync.WaitGroup
	for i := range got {
		wg.Go(func() { got[i] = s.getOrCreate(k) })
	}
	wg.Wait()
	for _, e := range got {
		if e != got[0] {
			t.Fatal("getOrCreate returned different entries for one key")
		}
	}
	n := 0
	for _, sh := range s.shards {
		n += len(sh.m)
	}
	if n != 1 {
		t.Fatalf("entries in map = %d, want 1", n)
	}
}

// A zero FlushInterval would panic in RunFlusher; a zero DBTimeout would fail every write, so no row would
// ever be flushed and nothing would say why.
func TestNewRejectsBadConfig(t *testing.T) {
	sch, err := schema.New("t", []schema.Column{{Name: "id", Type: schema.Int8}}, []int{0})
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Config){
		"NumShards 0":           func(c *Config) { c.NumShards = 0 },
		"NumShards -4":          func(c *Config) { c.NumShards = -4 },
		"NumShards 3":           func(c *Config) { c.NumShards = 3 },
		"NumShards 6":           func(c *Config) { c.NumShards = 6 },
		"FlushInterval 0":       func(c *Config) { c.FlushInterval = 0 },
		"DBTimeout 0":           func(c *Config) { c.DBTimeout = 0 },
		"DBTimeout < 0":         func(c *Config) { c.DBTimeout = -time.Second },
		"OpFenceTimeout 0":      func(c *Config) { c.OpFenceTimeout = 0 },
		"EvictInterval 0":       func(c *Config) { c.EvictInterval = 0 },
		"MaxSweepRounds 0":      func(c *Config) { c.MaxSweepRounds = 0 },
		"MaxEntries 0":          func(c *Config) { c.MaxEntries = 0 },
		"IdleTTL < 0":           func(c *Config) { c.IdleTTL = -time.Second },
		"NegativeIdleTTL < 0":   func(c *Config) { c.NegativeIdleTTL = -time.Second },
		"FlushBatchMax 0":       func(c *Config) { c.FlushBatchMax = 0 },
		"MaxDirty 0":            func(c *Config) { c.MaxDirty = 0 },
		"MaxDirtyAge < 0":       func(c *Config) { c.MaxDirtyAge = -time.Second },
		"EpochCheckInterval 0":  func(c *Config) { c.EpochCheckInterval = 0 },
		"GenLogRetention 0":     func(c *Config) { c.GenLogRetention = 0 },
		"GenLogCleanInterval 0": func(c *Config) { c.GenLogCleanInterval = 0 },
	} {
		cfg := DefaultConfig()
		change(&cfg)
		if _, err := New(sch, fakedb.New(), Ownership{}, cfg); err == nil {
			t.Errorf("New accepted %s", name)
		}
	}
}
