package ledger

import (
	"cmp"
	"encoding/binary"
	"errors"
	"maps"
	"math/bits"
	"slices"
	"strings"

	"github.com/Easlkad/quorum/rsm"
)

// Store is the ledger, an rsm.Machine: writes are batches made by
// EncodeEvents, reads queries made by EncodeQuery.
type Store struct {
	accounts  map[string]*Account
	transfers map[string]*Transfer
	// seq is the Seq of the latest transfer.
	seq uint64
}

// NewStore returns an empty ledger.
func NewStore() *Store {
	return &Store{accounts: map[string]*Account{}, transfers: map[string]*Transfer{}}
}

// Apply applies a batch atomically and returns a code per event. If an
// event fails, it gets its code, the others BatchFailed, and the ledger is
// left as it was.
func (s *Store) Apply(cmd []byte) ([]byte, error) {
	events, err := DecodeEvents(cmd)
	if err != nil {
		return nil, err
	}
	codes := make([]Code, len(events))
	var undo []func()
	for i, e := range events {
		var c Code
		switch e.Kind {
		case CreateAccount:
			c = s.createAccount(e.Account, &undo)
		case CreateTransfer:
			c = s.createTransfer(e.Transfer, &undo)
		case Purge:
			c = s.purge(e.Prefix, &undo)
		}
		if c == OK || c == Exists {
			codes[i] = c
			continue
		}
		for j := len(undo) - 1; j >= 0; j-- {
			undo[j]()
		}
		for j := range codes {
			codes[j] = BatchFailed
		}
		codes[i] = c
		break
	}
	return encodeCodes(codes), nil
}

func (s *Store) createAccount(a Account, undo *[]func()) Code {
	switch {
	case !ValidID(a.ID):
		return InvalidID
	case a.Flags&^(DebitsMustNotExceedCredits|CreditsMustNotExceedDebits) != 0,
		a.Flags == DebitsMustNotExceedCredits|CreditsMustNotExceedDebits:
		return InvalidFlags
	}
	if old, ok := s.accounts[a.ID]; ok {
		if old.Flags == a.Flags {
			return Exists
		}
		return ExistsDifferent
	}
	if len(s.accounts) >= MaxAccounts {
		return Full
	}
	s.accounts[a.ID] = &Account{ID: a.ID, Flags: a.Flags}
	*undo = append(*undo, func() { delete(s.accounts, a.ID) })
	return OK
}

func (s *Store) createTransfer(t Transfer, undo *[]func()) Code {
	t.Seq, t.State = 0, 0
	kind := t.Flags & (Pending | PostPending | VoidPending)
	switch {
	case !ValidID(t.ID):
		return InvalidID
	case t.Flags != kind || bits.OnesCount8(uint8(kind)) > 1:
		return InvalidFlags
	case len(t.Note) > MaxNote:
		return InvalidNote
	}
	if old, ok := s.transfers[t.ID]; ok {
		if sameTransfer(old, t) {
			return Exists
		}
		return ExistsDifferent
	}
	if len(s.transfers) >= MaxTransfers {
		return Full
	}
	var c Code
	if kind == PostPending || kind == VoidPending {
		c = s.settle(&t, undo)
	} else {
		c = s.move(&t, undo)
	}
	if c != OK {
		return c
	}
	s.seq++
	t.Seq = s.seq
	s.transfers[t.ID] = &t
	*undo = append(*undo, func() { delete(s.transfers, t.ID); s.seq-- })
	return OK
}

// sameTransfer reports whether t, as a client sent it, repeats old. A post
// or void may leave out what the pending transfer fills in.
func sameTransfer(old *Transfer, t Transfer) bool {
	if old.Flags != t.Flags || old.PendingID != t.PendingID || old.Note != t.Note {
		return false
	}
	if t.Flags&(PostPending|VoidPending) != 0 {
		return (t.Debit == "" || t.Debit == old.Debit) && (t.Credit == "" || t.Credit == old.Credit) &&
			(t.Amount == 0 || t.Amount == old.Amount)
	}
	return old.Debit == t.Debit && old.Credit == t.Credit && old.Amount == t.Amount
}

// move makes a one-step or a pending transfer.
func (s *Store) move(t *Transfer, undo *[]func()) Code {
	switch {
	case t.PendingID != "":
		return PendingIDUnexpected
	case !ValidID(t.Debit) || !ValidID(t.Credit):
		return InvalidID
	case t.Debit == t.Credit:
		return SameAccount
	case t.Amount == 0:
		return ZeroAmount
	case t.Amount > MaxAmount:
		return AmountTooLarge
	}
	dr, cr := s.accounts[t.Debit], s.accounts[t.Credit]
	switch {
	case dr == nil:
		return DebitNotFound
	case cr == nil:
		return CreditNotFound
	}
	pending := t.Flags == Pending
	nd, nc := *dr, *cr
	var ok1, ok2 bool
	if pending {
		nd.DebitsPending, ok1 = add(dr.DebitsPending, t.Amount)
		nc.CreditsPending, ok2 = add(cr.CreditsPending, t.Amount)
	} else {
		nd.DebitsPosted, ok1 = add(dr.DebitsPosted, t.Amount)
		nc.CreditsPosted, ok2 = add(cr.CreditsPosted, t.Amount)
	}
	if !ok1 || !ok2 {
		return Overflow
	}
	if c := within(nd, nc); c != OK {
		return c
	}
	if pending {
		t.State = Open
	}
	s.replace(dr, nd, undo)
	s.replace(cr, nc, undo)
	return OK
}

// settle posts or voids the pending transfer t names.
func (s *Store) settle(t *Transfer, undo *[]func()) Code {
	if t.PendingID == "" {
		return PendingIDMissing
	}
	p := s.transfers[t.PendingID]
	switch {
	case p == nil:
		return PendingNotFound
	case p.Flags != Pending:
		return NotPending
	case p.State == Posted:
		return AlreadyPosted
	case p.State == Voided:
		return AlreadyVoided
	case t.Debit != "" && t.Debit != p.Debit, t.Credit != "" && t.Credit != p.Credit:
		return AccountMismatch
	case t.Amount != 0 && t.Amount != p.Amount:
		return AmountMismatch
	}
	t.Debit, t.Credit, t.Amount = p.Debit, p.Credit, p.Amount
	// An account with an open transfer cannot have been purged.
	dr, cr := s.accounts[p.Debit], s.accounts[p.Credit]
	nd, nc := *dr, *cr
	nd.DebitsPending -= p.Amount
	nc.CreditsPending -= p.Amount
	state := Voided
	if t.Flags == PostPending {
		var ok1, ok2 bool
		nd.DebitsPosted, ok1 = add(dr.DebitsPosted, p.Amount)
		nc.CreditsPosted, ok2 = add(cr.CreditsPosted, p.Amount)
		if !ok1 || !ok2 {
			return Overflow
		}
		state = Posted
	}
	// Posting moves a reserved amount from pending to posted, which leaves
	// the sums the limits compare unchanged; voiding lowers them.
	s.replace(dr, nd, undo)
	s.replace(cr, nc, undo)
	p.State = state
	*undo = append(*undo, func() { p.State = Open })
	return OK
}

// within checks the limits of a transfer's accounts after it.
func within(dr, cr Account) Code {
	if dr.Flags&DebitsMustNotExceedCredits != 0 {
		if d, ok := add(dr.DebitsPending, dr.DebitsPosted); !ok || d > dr.CreditsPosted {
			return ExceedsCredits
		}
	}
	if cr.Flags&CreditsMustNotExceedDebits != 0 {
		if c, ok := add(cr.CreditsPending, cr.CreditsPosted); !ok || c > cr.DebitsPosted {
			return ExceedsDebits
		}
	}
	return OK
}

func add(a, b uint64) (uint64, bool) {
	sum, carry := bits.Add64(a, b, 0)
	return sum, carry == 0
}

// replace sets *a to v, remembering how to undo it.
func (s *Store) replace(a *Account, v Account, undo *[]func()) {
	old := *a
	*a = v
	*undo = append(*undo, func() { *a = old })
}

func (s *Store) purge(prefix string, undo *[]func()) Code {
	if !ValidID(prefix) {
		return InvalidID
	}
	var accounts []*Account
	for id, a := range s.accounts {
		if strings.HasPrefix(id, prefix) {
			if a.DebitsPending != 0 || a.CreditsPending != 0 || a.DebitsPosted != a.CreditsPosted {
				return NotSettled
			}
			accounts = append(accounts, a)
		}
	}
	var transfers []*Transfer
	for id, t := range s.transfers {
		if strings.HasPrefix(id, prefix) {
			if t.State == Open {
				return NotSettled
			}
			transfers = append(transfers, t)
		}
	}
	for _, a := range accounts {
		delete(s.accounts, a.ID)
	}
	for _, t := range transfers {
		delete(s.transfers, t.ID)
	}
	*undo = append(*undo, func() {
		for _, a := range accounts {
			s.accounts[a.ID] = a
		}
		for _, t := range transfers {
			s.transfers[t.ID] = t
		}
	})
	return OK
}

// Read answers a query. A query that does not decode gets an empty answer.
func (s *Store) Read(query []byte) []byte {
	q, err := DecodeQuery(query)
	if err != nil {
		return encodeAnswer(Answer{})
	}
	return encodeAnswer(s.Query(q))
}

// Query answers q.
func (s *Store) Query(q Query) Answer {
	limit := q.Limit
	if limit <= 0 || limit > MaxList {
		limit = MaxList
	}
	var a Answer
	switch q.Kind {
	case LookupAccounts:
		for _, id := range q.IDs {
			if acc, ok := s.accounts[id]; ok {
				a.Accounts = append(a.Accounts, *acc)
			}
		}
	case LookupTransfers:
		for _, id := range q.IDs {
			if t, ok := s.transfers[id]; ok {
				a.Transfers = append(a.Transfers, *t)
			}
		}
	case ListAccounts:
		for id, acc := range s.accounts {
			if strings.HasPrefix(id, q.Prefix) && id > q.After {
				a.Accounts = append(a.Accounts, *acc)
			}
		}
		slices.SortFunc(a.Accounts, func(x, y Account) int { return strings.Compare(x.ID, y.ID) })
		a.Accounts = a.Accounts[:min(limit, len(a.Accounts))]
	case ListTransfers:
		for id, t := range s.transfers {
			if strings.HasPrefix(id, q.Prefix) && t.Seq > q.AfterSeq && (!q.OpenOnly || t.State == Open) {
				a.Transfers = append(a.Transfers, *t)
			}
		}
		slices.SortFunc(a.Transfers, func(x, y Transfer) int { return cmp.Compare(x.Seq, y.Seq) })
		a.Transfers = a.Transfers[:min(limit, len(a.Transfers))]
	case Totals:
		a.Sums = s.Sums()
	}
	return a
}

// Sums totals the ledger. The sums wrap around past 2^64, which keeps
// debits equal to credits whenever the true sums are.
func (s *Store) Sums() Sums {
	sum := Sums{Accounts: len(s.accounts), Transfers: len(s.transfers)}
	for _, a := range s.accounts {
		sum.DebitsPending += a.DebitsPending
		sum.DebitsPosted += a.DebitsPosted
		sum.CreditsPending += a.CreditsPending
		sum.CreditsPosted += a.CreditsPosted
	}
	for _, t := range s.transfers {
		if t.State == Open {
			sum.Open++
		}
	}
	return sum
}

// Snapshot encodes the ledger: the latest Seq, then the accounts in ID order
// and the transfers in ID order, each preceded by its count.
func (s *Store) Snapshot() []byte {
	b := binary.AppendUvarint(nil, s.seq)
	b = binary.AppendUvarint(b, uint64(len(s.accounts)))
	for _, id := range slices.Sorted(maps.Keys(s.accounts)) {
		b = appendAccount(b, *s.accounts[id])
	}
	b = binary.AppendUvarint(b, uint64(len(s.transfers)))
	for _, id := range slices.Sorted(maps.Keys(s.transfers)) {
		b = appendTransfer(b, *s.transfers[id])
	}
	return b
}

var errCorruptSnapshot = errors.New("ledger: malformed snapshot")

// Restore replaces the ledger with a snapshot's. On error it is unchanged.
func (s *Store) Restore(data []byte) error {
	r := rsm.Reader{B: data, OK: true}
	seq := r.Uvarint()
	accounts := map[string]*Account{}
	prev := ""
	for i := range r.Count() {
		a := readAccount(&r)
		if i > 0 && a.ID <= prev {
			r.OK = false // out of order or repeated
		}
		accounts[a.ID], prev = &a, a.ID
	}
	transfers := map[string]*Transfer{}
	prev = ""
	for i := range r.Count() {
		t := readTransfer(&r)
		if i > 0 && t.ID <= prev || t.Seq > seq {
			r.OK = false
		}
		transfers[t.ID], prev = &t, t.ID
	}
	if !r.Done() {
		return errCorruptSnapshot
	}
	s.accounts, s.transfers, s.seq = accounts, transfers, seq
	return nil
}
