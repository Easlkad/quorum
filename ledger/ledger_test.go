package ledger_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/Easlkad/quorum/ledger"
)

const (
	credit = ledger.DebitsMustNotExceedCredits
	debit  = ledger.CreditsMustNotExceedDebits
)

func acct(id string, f ledger.AccountFlags) ledger.Event {
	return ledger.Event{Kind: ledger.CreateAccount, Account: ledger.Account{ID: id, Flags: f}}
}

func xfer(id, dr, cr string, amount uint64) ledger.Event {
	return ledger.Event{Kind: ledger.CreateTransfer, Transfer: ledger.Transfer{ID: id, Debit: dr, Credit: cr, Amount: amount}}
}

func pend(id, dr, cr string, amount uint64) ledger.Event {
	e := xfer(id, dr, cr, amount)
	e.Transfer.Flags = ledger.Pending
	return e
}

func settle(id, pending string, f ledger.TransferFlags) ledger.Event {
	return ledger.Event{Kind: ledger.CreateTransfer, Transfer: ledger.Transfer{ID: id, PendingID: pending, Flags: f}}
}

func purge(prefix string) ledger.Event { return ledger.Event{Kind: ledger.Purge, Prefix: prefix} }

// apply applies a batch and checks the invariants after it.
func apply(t *testing.T, s *ledger.Store, events ...ledger.Event) []ledger.Code {
	t.Helper()
	res, err := s.Apply(ledger.EncodeEvents(events...))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Check(); err != nil {
		t.Fatal(err)
	}
	return ledger.DecodeCodes(res)
}

func want(t *testing.T, s *ledger.Store, codes []ledger.Code, events ...ledger.Event) {
	t.Helper()
	if got := apply(t, s, events...); !slices.Equal(got, codes) {
		t.Fatalf("codes %v, want %v", got, codes)
	}
}

func ok(n int) []ledger.Code { return make([]ledger.Code, n) }

func account(t *testing.T, s *ledger.Store, id string) ledger.Account {
	t.Helper()
	a := s.Query(ledger.Query{Kind: ledger.LookupAccounts, IDs: []string{id}}).Accounts
	if len(a) != 1 {
		t.Fatalf("no account %s", id)
	}
	return a[0]
}

// balances returns credits minus debits, posted only, for each account.
func balances(t *testing.T, s *ledger.Store, ids ...string) []int64 {
	t.Helper()
	var out []int64
	for _, id := range ids {
		a := account(t, s, id)
		out = append(out, int64(a.CreditsPosted)-int64(a.DebitsPosted))
	}
	return out
}

// newBank returns a ledger with an unlimited bank account, a customer it
// funded with 1000 and an empty merchant.
func newBank(t *testing.T) *ledger.Store {
	t.Helper()
	s := ledger.NewStore()
	want(t, s, ok(4), acct("bank", 0), acct("cust", credit), acct("shop", credit), xfer("fund", "bank", "cust", 1000))
	return s
}

func TestPaymentFlow(t *testing.T) {
	s := newBank(t)
	// Authorize: reserve 300 on the customer.
	want(t, s, ok(1), pend("p1", "cust", "shop", 300))
	if a := account(t, s, "cust"); a.DebitsPending != 300 || a.CreditsPosted != 1000 {
		t.Fatalf("customer after hold: %+v", a)
	}
	// What is reserved cannot be spent twice.
	want(t, s, []ledger.Code{ledger.ExceedsCredits}, pend("p2", "cust", "shop", 701))
	want(t, s, ok(1), pend("p2", "cust", "shop", 700))
	// Capture one, release the other.
	want(t, s, ok(1), settle("c1", "p1", ledger.PostPending))
	want(t, s, ok(1), settle("v2", "p2", ledger.VoidPending))
	if got := balances(t, s, "bank", "cust", "shop"); !slices.Equal(got, []int64{-1000, 700, 300}) {
		t.Fatalf("balances %v", got)
	}
	if a := account(t, s, "cust"); a.DebitsPending != 0 {
		t.Fatalf("hold leaked: %+v", a)
	}
	// A pending transfer settles once.
	want(t, s, []ledger.Code{ledger.AlreadyPosted}, settle("c1b", "p1", ledger.PostPending))
	want(t, s, []ledger.Code{ledger.AlreadyVoided}, settle("c2", "p2", ledger.PostPending))
	// Repeating the capture is harmless, with or without the filled-in fields.
	want(t, s, []ledger.Code{ledger.Exists}, settle("c1", "p1", ledger.PostPending))
	full := settle("c1", "p1", ledger.PostPending)
	full.Transfer.Debit, full.Transfer.Credit, full.Transfer.Amount = "cust", "shop", 300
	want(t, s, []ledger.Code{ledger.Exists}, full)
	// Refund.
	want(t, s, ok(1), xfer("r1", "shop", "cust", 300))
	want(t, s, []ledger.Code{ledger.ExceedsCredits}, xfer("r2", "shop", "cust", 1))
	if got := balances(t, s, "bank", "cust", "shop"); !slices.Equal(got, []int64{-1000, 1000, 0}) {
		t.Fatalf("balances after refund %v", got)
	}
	tr := s.Query(ledger.Query{Kind: ledger.LookupTransfers, IDs: []string{"p1", "c1", "missing", "p2"}}).Transfers
	if len(tr) != 3 || tr[0].State != ledger.Posted || tr[2].State != ledger.Voided ||
		tr[1].Debit != "cust" || tr[1].Amount != 300 || tr[1].Seq <= tr[0].Seq {
		t.Fatalf("transfers %+v", tr)
	}
}

func TestBatchIsAtomic(t *testing.T) {
	s := newBank(t)
	before := s.Snapshot()
	want(t, s, []ledger.Code{ledger.BatchFailed, ledger.BatchFailed, ledger.BatchFailed, ledger.CreditNotFound, ledger.BatchFailed},
		acct("new", credit), xfer("a", "bank", "new", 50), pend("b", "cust", "new", 10), xfer("c", "new", "gone", 5),
		xfer("d", "bank", "cust", 1))
	if !bytes.Equal(s.Snapshot(), before) {
		t.Fatal("a failed batch changed the ledger")
	}
	// A settle undone with its batch leaves the pending transfer open.
	want(t, s, ok(1), pend("p", "cust", "shop", 100))
	before = s.Snapshot()
	want(t, s, []ledger.Code{ledger.BatchFailed, ledger.ZeroAmount}, settle("c", "p", ledger.PostPending), xfer("z", "bank", "cust", 0))
	if !bytes.Equal(s.Snapshot(), before) {
		t.Fatal("a failed batch changed the ledger")
	}
	// A batch that only repeats itself succeeds.
	events := []ledger.Event{acct("x", 0), xfer("x1", "bank", "x", 5), settle("c", "p", ledger.VoidPending)}
	want(t, s, ok(3), events...)
	codes := apply(t, s, events...)
	if !ledger.Succeeded(codes) || codes[0] != ledger.Exists {
		t.Fatalf("repeated batch: %v", codes)
	}
}

func TestExists(t *testing.T) {
	s := newBank(t)
	want(t, s, []ledger.Code{ledger.Exists}, acct("cust", credit))
	want(t, s, []ledger.Code{ledger.ExistsDifferent}, acct("cust", 0))
	want(t, s, []ledger.Code{ledger.Exists}, xfer("fund", "bank", "cust", 1000))
	for _, e := range []ledger.Event{xfer("fund", "bank", "cust", 999), xfer("fund", "bank", "shop", 1000), pend("fund", "bank", "cust", 1000)} {
		want(t, s, []ledger.Code{ledger.ExistsDifferent}, e)
	}
	note := xfer("fund", "bank", "cust", 1000)
	note.Transfer.Note = "other"
	want(t, s, []ledger.Code{ledger.ExistsDifferent}, note)
}

func TestRejects(t *testing.T) {
	s := newBank(t)
	want(t, s, ok(3), acct("loan", debit), pend("p", "cust", "shop", 10), xfer("lend", "loan", "bank", 100))
	for code, e := range map[ledger.Code]ledger.Event{
		ledger.InvalidID:           xfer("bad id", "bank", "cust", 1),
		ledger.SameAccount:         xfer("t", "bank", "bank", 1),
		ledger.ZeroAmount:          xfer("t", "bank", "cust", 0),
		ledger.AmountTooLarge:      xfer("t", "bank", "cust", ledger.MaxAmount+1),
		ledger.DebitNotFound:       xfer("t", "nobody", "cust", 1),
		ledger.CreditNotFound:      xfer("t", "bank", "nobody", 1),
		ledger.ExceedsCredits:      xfer("t", "shop", "bank", 1),
		ledger.ExceedsDebits:       xfer("t", "bank", "loan", 101),
		ledger.PendingIDMissing:    settle("t", "", ledger.PostPending),
		ledger.PendingNotFound:     settle("t", "nope", ledger.VoidPending),
		ledger.NotPending:          settle("t", "fund", ledger.PostPending),
		ledger.InvalidFlags:        {Kind: ledger.CreateTransfer, Transfer: ledger.Transfer{ID: "t", PendingID: "p", Flags: ledger.PostPending | ledger.VoidPending}},
		ledger.PendingIDUnexpected: {Kind: ledger.CreateTransfer, Transfer: ledger.Transfer{ID: "t", Debit: "bank", Credit: "cust", Amount: 1, PendingID: "p"}},
		ledger.AccountMismatch:     {Kind: ledger.CreateTransfer, Transfer: ledger.Transfer{ID: "t", Debit: "bank", PendingID: "p", Flags: ledger.PostPending}},
		ledger.AmountMismatch:      {Kind: ledger.CreateTransfer, Transfer: ledger.Transfer{ID: "t", Amount: 9, PendingID: "p", Flags: ledger.PostPending}},
		ledger.InvalidNote:         {Kind: ledger.CreateTransfer, Transfer: ledger.Transfer{ID: "t", Debit: "bank", Credit: "cust", Amount: 1, Note: string(make([]byte, ledger.MaxNote+1))}},
	} {
		before := s.Snapshot()
		if got := apply(t, s, e); !slices.Equal(got, []ledger.Code{code}) {
			t.Errorf("%v: got %v, want %v", e, got, code)
		}
		if !bytes.Equal(s.Snapshot(), before) {
			t.Fatalf("%v: rejected event changed the ledger", e)
		}
	}
	want(t, s, []ledger.Code{ledger.InvalidFlags}, acct("both", credit|debit))
	want(t, s, []ledger.Code{ledger.InvalidFlags}, acct("high", 8))
}

// An account near 2^64 refuses what would overflow it.
func TestOverflow(t *testing.T) {
	// Getting there through the API would take 2^64/MaxAmount transfers,
	// so restore a snapshot made by hand: seq 1, accounts a and b with
	// 2^64-6 posted, and the transfer that put it there.
	var b []byte
	b = append(b, 1, 2)
	b = append(b, 1, 'a', 0, 0)
	b = appendUvarint(b, ^uint64(0)-5)
	b = append(b, 0, 0)
	b = append(b, 1, 'b', 0, 0, 0, 0)
	b = appendUvarint(b, ^uint64(0)-5)
	b = append(b, 1) // one transfer making those totals
	b = append(b, 1, 'x', 1, 'a', 1, 'b')
	b = appendUvarint(b, ^uint64(0)-5)
	b = append(b, 0, 0, 0, 1, 0)
	s := ledger.NewStore()
	if err := s.Restore(b); err != nil {
		t.Fatal(err)
	}
	want(t, s, []ledger.Code{ledger.Overflow}, xfer("y", "a", "b", 6))
	want(t, s, ok(1), xfer("y", "a", "b", 5))
}

func appendUvarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func TestPurge(t *testing.T) {
	s := newBank(t)
	want(t, s, ok(4), acct("s1:cust", credit), acct("s1:shop", credit), xfer("s1:fund", "bank", "s1:cust", 100),
		pend("s1:p", "s1:cust", "s1:shop", 40))
	want(t, s, []ledger.Code{ledger.NotSettled}, purge("s1:"))
	want(t, s, ok(1), settle("s1:c", "s1:p", ledger.PostPending))
	want(t, s, []ledger.Code{ledger.NotSettled}, purge("s1:"))
	// Sweep what is left back to the bank, then purge.
	want(t, s, ok(3), xfer("s1:sweep1", "s1:cust", "bank", 60), xfer("s1:sweep2", "s1:shop", "bank", 40), purge("s1:"))
	if a := s.Query(ledger.Query{Kind: ledger.ListAccounts, Prefix: "s1:"}).Accounts; len(a) != 0 {
		t.Fatalf("accounts left: %v", a)
	}
	if tr := s.Query(ledger.Query{Kind: ledger.ListTransfers, Prefix: "s1:"}).Transfers; len(tr) != 0 {
		t.Fatalf("transfers left: %v", tr)
	}
	sum := s.Sums()
	if sum.Accounts != 3 || sum.Transfers != 1 || sum.DebitsPosted != 1100 {
		t.Fatalf("sums after purge %+v", sum)
	}
	// Seq keeps counting, so a list cursor stays valid.
	want(t, s, ok(1), xfer("next", "bank", "cust", 1))
	if tr := s.Query(ledger.Query{Kind: ledger.LookupTransfers, IDs: []string{"next"}}).Transfers; tr[0].Seq != 7 {
		t.Fatalf("seq after purge %d, want 7", tr[0].Seq)
	}
	want(t, s, []ledger.Code{ledger.InvalidID}, purge(""))
}

func TestQueries(t *testing.T) {
	s := newBank(t)
	for i := range 5 {
		want(t, s, ok(2), acct(fmt.Sprintf("s:%d", i), 0), pend(fmt.Sprintf("s:p%d", i), "bank", fmt.Sprintf("s:%d", i), 1))
	}
	want(t, s, ok(1), settle("s:c", "s:p1", ledger.PostPending))
	a := s.Query(ledger.Query{Kind: ledger.ListAccounts, Prefix: "s:", After: "s:1", Limit: 2}).Accounts
	if len(a) != 2 || a[0].ID != "s:2" || a[1].ID != "s:3" {
		t.Fatalf("listed %v", a)
	}
	tr := s.Query(ledger.Query{Kind: ledger.ListTransfers, Prefix: "s:", OpenOnly: true}).Transfers
	if len(tr) != 4 || tr[0].ID != "s:p0" || tr[1].ID != "s:p2" {
		t.Fatalf("open %v", tr)
	}
	tr = s.Query(ledger.Query{Kind: ledger.ListTransfers, AfterSeq: tr[1].Seq, Limit: 1}).Transfers
	if len(tr) != 1 || tr[0].ID != "s:p3" {
		t.Fatalf("after cursor %v", tr)
	}
	sum := s.Query(ledger.Query{Kind: ledger.Totals}).Sums
	if sum.Open != 4 || sum.Accounts != 8 || sum.Transfers != 7 || sum.DebitsPending != 4 || sum.CreditsPosted != 1001 {
		t.Fatalf("sums %+v", sum)
	}
	// Read goes through the encoding.
	got, err := ledger.DecodeAnswer(s.Read(ledger.EncodeQuery(ledger.Query{Kind: ledger.Totals})))
	if err != nil || got.Sums != sum {
		t.Fatalf("Read = %+v, %v", got, err)
	}
	if got, err := ledger.DecodeAnswer(s.Read([]byte{0xff})); err != nil || got.Sums != (ledger.Sums{}) {
		t.Fatalf("Read(garbage) = %+v, %v", got, err)
	}
}

func TestEncoding(t *testing.T) {
	events := []ledger.Event{acct("a", credit), pend("t", "a", "b", 1<<40), settle("u", "t", ledger.VoidPending), purge("p:")}
	events[1].Transfer.Note = "note"
	cmd := ledger.EncodeEvents(events...)
	got, err := ledger.DecodeEvents(cmd)
	if err != nil || !slices.Equal(got, events) {
		t.Fatalf("DecodeEvents = %v, %v", got, err)
	}
	for i := range cmd {
		if _, err := ledger.DecodeEvents(cmd[:i]); err == nil {
			t.Errorf("decoded a batch cut to %d of %d bytes", i, len(cmd))
		}
	}
	for name, b := range map[string][]byte{
		"trailing":     append(slices.Clone(cmd), 0),
		"empty batch":  ledger.EncodeEvents(),
		"unknown kind": ledger.EncodeEvents(ledger.Event{Kind: 9}),
		"too many":     ledger.EncodeEvents(make([]ledger.Event, ledger.MaxBatch+1)...),
	} {
		if _, err := ledger.DecodeEvents(b); err == nil {
			t.Errorf("%s: decoded", name)
		}
	}

	q := ledger.Query{Kind: ledger.ListTransfers, IDs: []string{"a", "b"}, Prefix: "p", After: "x", AfterSeq: 7, Limit: 9, OpenOnly: true}
	qb := ledger.EncodeQuery(q)
	if got, err := ledger.DecodeQuery(qb); err != nil || !slices.Equal(got.IDs, q.IDs) || got.Prefix != q.Prefix ||
		got.After != q.After || got.AfterSeq != 7 || got.Limit != 9 || !got.OpenOnly {
		t.Fatalf("DecodeQuery = %+v, %v", got, err)
	}
	for i := range qb {
		if _, err := ledger.DecodeQuery(qb[:i]); err == nil {
			t.Errorf("decoded a query cut to %d of %d bytes", i, len(qb))
		}
	}
	for name, q := range map[string]ledger.Query{
		"kind":  {Kind: 9},
		"limit": {Kind: ledger.Totals, Limit: ledger.MaxList + 1},
		"ids":   {Kind: ledger.LookupAccounts, IDs: make([]string, ledger.MaxLookup+1)},
	} {
		if _, err := ledger.DecodeQuery(ledger.EncodeQuery(q)); err == nil {
			t.Errorf("%s: decoded", name)
		}
	}
}

func TestValidate(t *testing.T) {
	long := string(make([]byte, ledger.MaxID+1))
	for name, c := range map[string]struct {
		read bool
		cmd  []byte
		ok   bool
	}{
		"batch":      {false, ledger.EncodeEvents(xfer("t", "a", "b", 1)), true},
		"bad id ok":  {false, ledger.EncodeEvents(xfer("bad id", "a", "b", 1)), true}, // the ledger answers InvalidID
		"long field": {false, ledger.EncodeEvents(xfer(long, "a", "b", 1)), false},
		"garbage":    {false, []byte{1, 9}, false},
		"query":      {true, ledger.EncodeQuery(ledger.Query{Kind: ledger.LookupAccounts, IDs: []string{"a"}}), true},
		"query id":   {true, ledger.EncodeQuery(ledger.Query{Kind: ledger.LookupAccounts, IDs: []string{"a b"}}), false},
		"long pfx":   {true, ledger.EncodeQuery(ledger.Query{Kind: ledger.ListAccounts, Prefix: long}), false},
		"write read": {true, ledger.EncodeEvents(xfer("t", "a", "b", 1)), false},
	} {
		if err := ledger.Validate(c.read, c.cmd); (err == nil) != c.ok {
			t.Errorf("%s: Validate = %v", name, err)
		}
	}
}

func TestSnapshot(t *testing.T) {
	s := newBank(t)
	want(t, s, ok(3), pend("p", "cust", "shop", 10), pend("q", "cust", "shop", 20), settle("c", "q", ledger.PostPending))
	data := s.Snapshot()
	for range 20 {
		if !bytes.Equal(s.Snapshot(), data) {
			t.Fatal("two snapshots of one ledger differ")
		}
	}
	r := ledger.NewStore()
	if err := r.Restore(data); err != nil || !bytes.Equal(r.Snapshot(), data) || r.Check() != nil {
		t.Fatalf("restore: %v", err)
	}
	if !bytes.Equal(s.Clone().Snapshot(), data) {
		t.Fatal("clone differs")
	}
	// The restored ledger carries on where the first left off.
	want(t, r, ok(1), settle("v", "p", ledger.VoidPending))
	want(t, s, ok(1), settle("v", "p", ledger.VoidPending))
	if !bytes.Equal(r.Snapshot(), s.Snapshot()) {
		t.Fatal("ledgers diverged after restore")
	}

	for i := range data {
		if err := r.Restore(data[:i]); err == nil {
			t.Errorf("restored a snapshot cut to %d of %d bytes", i, len(data))
		}
	}
	if err := r.Restore(append(slices.Clone(data), 0)); err == nil {
		t.Error("restored a snapshot with trailing bytes")
	}
	twice := ledger.NewStore()
	if err := twice.Restore([]byte{0, 2, 1, 'a', 0, 0, 0, 0, 0, 1, 'a', 0, 0, 0, 0, 0, 0}); err == nil {
		t.Error("restored a snapshot listing an account twice")
	}
	if !bytes.Equal(r.Snapshot(), s.Snapshot()) {
		t.Fatal("failed restores changed the ledger")
	}
}

// Random batches keep every invariant, and a failed batch changes nothing.
func TestRandom(t *testing.T) {
	seen := map[ledger.Code]int{}
	defer func() {
		// The generator must reach the interesting outcomes.
		for _, c := range []ledger.Code{ledger.OK, ledger.Exists, ledger.ExistsDifferent, ledger.ExceedsCredits,
			ledger.ExceedsDebits, ledger.AlreadyPosted, ledger.AlreadyVoided, ledger.PendingNotFound, ledger.NotSettled} {
			if seen[c] == 0 {
				t.Errorf("no event ended in %s; seen %v", c, seen)
			}
		}
	}()
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 1))
		g := NewGen()
		s := ledger.NewStore()
		for i := range 2000 {
			c := g.Next(rng, uint64(rng.IntN(3)+1), uint64(i+1))
			if c.Read {
				if _, err := ledger.DecodeAnswer(s.Read(c.Cmd)); err != nil {
					t.Fatal(err)
				}
				continue
			}
			before := s.Snapshot()
			codes := apply(t, s, mustDecode(t, c.Cmd)...)
			for _, c := range codes {
				seen[c]++
			}
			if !ledger.Succeeded(codes) && !bytes.Equal(s.Snapshot(), before) {
				t.Fatalf("seed %d: failed batch %v changed the ledger", seed, codes)
			}
		}
		r := ledger.NewStore()
		if err := r.Restore(s.Snapshot()); err != nil || !bytes.Equal(r.Snapshot(), s.Snapshot()) {
			t.Fatalf("seed %d: restore: %v", seed, err)
		}
	}
}

func mustDecode(t *testing.T, cmd []byte) []ledger.Event {
	t.Helper()
	events, err := ledger.DecodeEvents(cmd)
	if err != nil {
		t.Fatal(err)
	}
	return events
}
