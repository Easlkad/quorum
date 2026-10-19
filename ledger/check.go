package ledger

import (
	"fmt"
	"maps"
	"slices"
)

// Check verifies the ledger's invariants: debits equal credits, posted and
// pending alike; no account breaks its limit; every account's pending
// amounts are exactly those of its open transfers; every transfer is valid
// and numbered below the latest Seq, each number used once.
func (s *Store) Check() error {
	sum := s.Sums()
	if sum.DebitsPosted != sum.CreditsPosted {
		return fmt.Errorf("ledger: posted debits %d, credits %d", sum.DebitsPosted, sum.CreditsPosted)
	}
	if sum.DebitsPending != sum.CreditsPending {
		return fmt.Errorf("ledger: pending debits %d, credits %d", sum.DebitsPending, sum.CreditsPending)
	}
	type reserved struct{ debits, credits uint64 }
	held := map[string]reserved{}
	seqs := map[uint64]string{}
	for _, id := range slices.Sorted(maps.Keys(s.transfers)) {
		t := s.transfers[id]
		switch {
		case t.ID != id:
			return fmt.Errorf("ledger: transfer %s stored as %s", t.ID, id)
		case t.Seq == 0 || t.Seq > s.seq:
			return fmt.Errorf("ledger: transfer %s has seq %d, latest %d", id, t.Seq, s.seq)
		case seqs[t.Seq] != "":
			return fmt.Errorf("ledger: transfers %s and %s share seq %d", seqs[t.Seq], id, t.Seq)
		case t.Amount == 0 || t.Debit == t.Credit:
			return fmt.Errorf("ledger: transfer %s moves %d from %s to %s", id, t.Amount, t.Debit, t.Credit)
		case (t.Flags == Pending) != (t.State != 0):
			return fmt.Errorf("ledger: transfer %s with flags %d is %s", id, t.Flags, t.State)
		}
		seqs[t.Seq] = id
		if t.State == Open {
			d, c := held[t.Debit], held[t.Credit]
			d.debits += t.Amount
			c.credits += t.Amount
			held[t.Debit], held[t.Credit] = d, c
		}
	}
	for _, id := range slices.Sorted(maps.Keys(s.accounts)) {
		a := s.accounts[id]
		if a.ID != id {
			return fmt.Errorf("ledger: account %s stored as %s", a.ID, id)
		}
		if h := held[id]; a.DebitsPending != h.debits || a.CreditsPending != h.credits {
			return fmt.Errorf("ledger: account %s holds %d/%d pending, its open transfers %d/%d",
				id, a.DebitsPending, a.CreditsPending, h.debits, h.credits)
		}
		delete(held, id)
		if c := within(*a, *a); c != OK {
			return fmt.Errorf("ledger: account %s breaks its limit: %+v", id, *a)
		}
	}
	for id := range held {
		return fmt.Errorf("ledger: open transfers reserve on missing account %s", id)
	}
	return nil
}

// Clone returns a deep copy of the ledger.
func (s *Store) Clone() *Store {
	c := &Store{accounts: make(map[string]*Account, len(s.accounts)),
		transfers: make(map[string]*Transfer, len(s.transfers)), seq: s.seq}
	for id, a := range s.accounts {
		v := *a
		c.accounts[id] = &v
	}
	for id, t := range s.transfers {
		v := *t
		c.transfers[id] = &v
	}
	return c
}
