// Package ledger is a double-entry ledger, an rsm.Machine replicated with
// Raft.
//
// Money only moves between accounts: every transfer debits one account and
// credits another by the same amount, so across the ledger debits always
// equal credits. An account may forbid its debits to exceed its credits (a
// balance that cannot go negative) or the other way round.
//
// Transfers settle in one step or two. A pending transfer reserves its
// amount on both accounts; a later transfer posts it, moving the amount for
// good, or voids it, releasing the reservation. A write is a batch of events
// applied atomically: if one fails, none takes effect. Every account and
// transfer has an ID chosen by the client, and an event whose ID is taken
// either repeats the original (Exists, which counts as success and changes
// nothing) or conflicts with it (ExistsDifferent), so a client that does not
// know whether its write took effect can always send it again.
package ledger

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Easlkad/quorum/rsm"
)

// Limits on what the ledger holds and what a client may send.
const (
	MaxID        = 64
	MaxNote      = 64
	MaxBatch     = 32
	MaxLookup    = 64
	MaxList      = 256
	MaxAmount    = 1_000_000_000_000
	MaxAccounts  = 50_000
	MaxTransfers = 200_000
)

// AccountFlags constrain an account's balance.
type AccountFlags uint8

const (
	// DebitsMustNotExceedCredits keeps debits, pending included, at most
	// the posted credits: a balance that cannot go negative, as for money
	// held on someone's behalf.
	DebitsMustNotExceedCredits AccountFlags = 1 << iota
	// CreditsMustNotExceedDebits is the same the other way round.
	CreditsMustNotExceedDebits
)

// Account is an account and its totals. Its balance is its credits minus
// its debits; pending amounts are reserved but not yet moved.
type Account struct {
	ID             string
	Flags          AccountFlags
	DebitsPending  uint64
	DebitsPosted   uint64
	CreditsPending uint64
	CreditsPosted  uint64
}

// TransferFlags make a transfer one step of a two-step transfer.
type TransferFlags uint8

const (
	// Pending reserves the amount until a later transfer posts or voids it.
	Pending TransferFlags = 1 << iota
	// PostPending moves the amount PendingID reserved.
	PostPending
	// VoidPending releases the amount PendingID reserved.
	VoidPending
)

// State is where a pending transfer stands.
type State uint8

const (
	Open State = iota + 1
	Posted
	Voided
)

func (s State) String() string {
	switch s {
	case Open:
		return "open"
	case Posted:
		return "posted"
	case Voided:
		return "voided"
	}
	return ""
}

// Transfer moves Amount from Debit to Credit. To post or void a pending
// transfer, PendingID names it; Debit, Credit and Amount may then be left
// zero, which means the pending transfer's. The ledger fills them in and
// numbers transfers by Seq, in the order they were made; State tracks a
// pending transfer.
type Transfer struct {
	ID        string
	Debit     string
	Credit    string
	Amount    uint64
	Flags     TransferFlags
	PendingID string
	Note      string
	Seq       uint64
	State     State
}

// EventKind is the kind of a write event.
type EventKind uint8

const (
	CreateAccount EventKind = iota + 1
	CreateTransfer
	// Purge removes every account and transfer whose ID starts with
	// Prefix. Accounts must be settled, with no pending amounts and equal
	// debits and credits, and no such transfer may be open.
	Purge
)

// Event is one change in a write batch. Account goes with CreateAccount
// (only ID and Flags), Transfer with CreateTransfer (not Seq and State) and
// Prefix with Purge.
type Event struct {
	Kind     EventKind
	Account  Account
	Transfer Transfer
	Prefix   string
}

// Code is the outcome of an event.
type Code uint8

const (
	OK Code = iota
	// Exists: the same account or transfer was already made; nothing
	// changed. It counts as success.
	Exists
	// ExistsDifferent: the ID is taken by a different account or transfer.
	ExistsDifferent
	// BatchFailed: another event of the batch failed, so this one did not
	// take effect.
	BatchFailed
	InvalidID
	InvalidFlags
	InvalidNote
	SameAccount
	ZeroAmount
	AmountTooLarge
	DebitNotFound
	CreditNotFound
	// ExceedsCredits: the debit account's debits would exceed its credits:
	// insufficient funds.
	ExceedsCredits
	ExceedsDebits
	Overflow
	PendingIDMissing
	PendingIDUnexpected
	PendingNotFound
	NotPending
	AlreadyPosted
	AlreadyVoided
	AccountMismatch
	AmountMismatch
	// NotSettled: Purge found an account with a balance or pending amounts,
	// or an open transfer.
	NotSettled
	// Full: the ledger holds as many accounts or transfers as it may.
	Full
)

var codeNames = [...]string{
	OK: "ok", Exists: "exists", ExistsDifferent: "exists_different", BatchFailed: "batch_failed",
	InvalidID: "invalid_id", InvalidFlags: "invalid_flags", InvalidNote: "invalid_note",
	SameAccount: "same_account", ZeroAmount: "zero_amount", AmountTooLarge: "amount_too_large",
	DebitNotFound: "debit_not_found", CreditNotFound: "credit_not_found",
	ExceedsCredits: "exceeds_credits", ExceedsDebits: "exceeds_debits", Overflow: "overflow",
	PendingIDMissing: "pending_id_missing", PendingIDUnexpected: "pending_id_unexpected",
	PendingNotFound: "pending_not_found", NotPending: "not_pending",
	AlreadyPosted: "already_posted", AlreadyVoided: "already_voided",
	AccountMismatch: "account_mismatch", AmountMismatch: "amount_mismatch",
	NotSettled: "not_settled", Full: "full",
}

func (c Code) String() string {
	if int(c) < len(codeNames) {
		return codeNames[c]
	}
	return fmt.Sprintf("Code(%d)", uint8(c))
}

// Succeeded reports whether every code of a batch is OK or Exists.
func Succeeded(codes []Code) bool {
	for _, c := range codes {
		if c != OK && c != Exists {
			return false
		}
	}
	return len(codes) > 0
}

// QueryKind is the kind of a read.
type QueryKind uint8

const (
	// LookupAccounts returns the accounts named by IDs that exist, in
	// order.
	LookupAccounts QueryKind = iota + 1
	// LookupTransfers does the same for transfers.
	LookupTransfers
	// ListAccounts returns, in ID order, up to Limit accounts whose ID
	// starts with Prefix and comes after After.
	ListAccounts
	// ListTransfers returns, in Seq order, up to Limit transfers whose ID
	// starts with Prefix and whose Seq is above AfterSeq; with OpenOnly,
	// only open pending transfers.
	ListTransfers
	// Totals sums the ledger.
	Totals
)

// Query is a read.
type Query struct {
	Kind     QueryKind
	IDs      []string
	Prefix   string
	After    string
	AfterSeq uint64
	Limit    int
	OpenOnly bool
}

// Sums are the ledger's totals. Debits equal credits, posted and pending
// alike.
type Sums struct {
	Accounts       int
	Transfers      int
	Open           int // pending transfers neither posted nor voided
	DebitsPending  uint64
	DebitsPosted   uint64
	CreditsPending uint64
	CreditsPosted  uint64
}

// Answer is what a read returns: the accounts or transfers it found, or
// the totals.
type Answer struct {
	Accounts  []Account
	Transfers []Transfer
	Sums      Sums
}

var (
	errCorrupt      = errors.New("ledger: malformed command")
	errCorruptQuery = errors.New("ledger: malformed query")
)

// EncodeEvents returns the write command for a batch.
func EncodeEvents(events ...Event) []byte {
	b := binary.AppendUvarint(nil, uint64(len(events)))
	for _, e := range events {
		b = append(b, byte(e.Kind))
		switch e.Kind {
		case CreateAccount:
			b = rsm.AppendString(b, e.Account.ID)
			b = append(b, byte(e.Account.Flags))
		case CreateTransfer:
			t := e.Transfer
			b = rsm.AppendString(b, t.ID)
			b = rsm.AppendString(b, t.Debit)
			b = rsm.AppendString(b, t.Credit)
			b = binary.AppendUvarint(b, t.Amount)
			b = append(b, byte(t.Flags))
			b = rsm.AppendString(b, t.PendingID)
			b = rsm.AppendString(b, t.Note)
		case Purge:
			b = rsm.AppendString(b, e.Prefix)
		}
	}
	return b
}

// DecodeEvents decodes a write command. It fails only on bytes EncodeEvents
// cannot have made, including a batch of none or more than MaxBatch events.
func DecodeEvents(b []byte) ([]Event, error) {
	r := rsm.Reader{B: b, OK: true}
	n := r.Count()
	if n == 0 || n > MaxBatch {
		return nil, errCorrupt
	}
	events := make([]Event, n)
	for i := range events {
		e := &events[i]
		e.Kind = EventKind(r.Byte())
		switch e.Kind {
		case CreateAccount:
			e.Account.ID = r.String()
			e.Account.Flags = AccountFlags(r.Byte())
		case CreateTransfer:
			t := &e.Transfer
			t.ID, t.Debit, t.Credit = r.String(), r.String(), r.String()
			t.Amount = r.Uvarint()
			t.Flags = TransferFlags(r.Byte())
			t.PendingID, t.Note = r.String(), r.String()
		case Purge:
			e.Prefix = r.String()
		default:
			return nil, errCorrupt
		}
	}
	if !r.Done() {
		return nil, errCorrupt
	}
	return events, nil
}

// encodeCodes returns the result of a write: a code per event.
func encodeCodes(codes []Code) []byte {
	b := make([]byte, len(codes))
	for i, c := range codes {
		b[i] = byte(c)
	}
	return b
}

// DecodeCodes decodes the result of a write.
func DecodeCodes(b []byte) []Code {
	codes := make([]Code, len(b))
	for i, c := range b {
		codes[i] = Code(c)
	}
	return codes
}

// EncodeQuery returns the read command for q.
func EncodeQuery(q Query) []byte {
	b := []byte{byte(q.Kind)}
	b = binary.AppendUvarint(b, uint64(len(q.IDs)))
	for _, id := range q.IDs {
		b = rsm.AppendString(b, id)
	}
	b = rsm.AppendString(b, q.Prefix)
	b = rsm.AppendString(b, q.After)
	b = binary.AppendUvarint(b, q.AfterSeq)
	b = binary.AppendUvarint(b, uint64(max(q.Limit, 0)))
	return append(b, boolByte(q.OpenOnly))
}

// DecodeQuery decodes a read command.
func DecodeQuery(b []byte) (Query, error) {
	if len(b) == 0 {
		return Query{}, errCorruptQuery
	}
	q := Query{Kind: QueryKind(b[0])}
	r := rsm.Reader{B: b[1:], OK: true}
	n := r.Count()
	if n > MaxLookup {
		return Query{}, errCorruptQuery
	}
	for range n {
		q.IDs = append(q.IDs, r.String())
	}
	q.Prefix, q.After = r.String(), r.String()
	q.AfterSeq = r.Uvarint()
	limit := r.Uvarint()
	open := r.Byte()
	if !r.Done() || q.Kind < LookupAccounts || q.Kind > Totals || limit > MaxList || open > 1 {
		return Query{}, errCorruptQuery
	}
	q.Limit, q.OpenOnly = int(limit), open == 1
	return q, nil
}

// encodeAnswer returns the result of a read.
func encodeAnswer(a Answer) []byte {
	b := binary.AppendUvarint(nil, uint64(len(a.Accounts)))
	for _, acc := range a.Accounts {
		b = appendAccount(b, acc)
	}
	b = binary.AppendUvarint(b, uint64(len(a.Transfers)))
	for _, t := range a.Transfers {
		b = appendTransfer(b, t)
	}
	s := a.Sums
	for _, v := range []uint64{uint64(s.Accounts), uint64(s.Transfers), uint64(s.Open),
		s.DebitsPending, s.DebitsPosted, s.CreditsPending, s.CreditsPosted} {
		b = binary.AppendUvarint(b, v)
	}
	return b
}

// DecodeAnswer decodes the result of a read.
func DecodeAnswer(b []byte) (Answer, error) {
	r := rsm.Reader{B: b, OK: true}
	var a Answer
	for range r.Count() {
		a.Accounts = append(a.Accounts, readAccount(&r))
	}
	for range r.Count() {
		a.Transfers = append(a.Transfers, readTransfer(&r))
	}
	s := &a.Sums
	s.Accounts, s.Transfers, s.Open = int(r.Uvarint()), int(r.Uvarint()), int(r.Uvarint())
	s.DebitsPending, s.DebitsPosted = r.Uvarint(), r.Uvarint()
	s.CreditsPending, s.CreditsPosted = r.Uvarint(), r.Uvarint()
	if !r.Done() {
		return Answer{}, errors.New("ledger: malformed answer")
	}
	return a, nil
}

func appendAccount(b []byte, a Account) []byte {
	b = rsm.AppendString(b, a.ID)
	b = append(b, byte(a.Flags))
	b = binary.AppendUvarint(b, a.DebitsPending)
	b = binary.AppendUvarint(b, a.DebitsPosted)
	b = binary.AppendUvarint(b, a.CreditsPending)
	return binary.AppendUvarint(b, a.CreditsPosted)
}

func readAccount(r *rsm.Reader) Account {
	a := Account{ID: r.String(), Flags: AccountFlags(r.Byte())}
	a.DebitsPending, a.DebitsPosted = r.Uvarint(), r.Uvarint()
	a.CreditsPending, a.CreditsPosted = r.Uvarint(), r.Uvarint()
	return a
}

func appendTransfer(b []byte, t Transfer) []byte {
	b = rsm.AppendString(b, t.ID)
	b = rsm.AppendString(b, t.Debit)
	b = rsm.AppendString(b, t.Credit)
	b = binary.AppendUvarint(b, t.Amount)
	b = append(b, byte(t.Flags))
	b = rsm.AppendString(b, t.PendingID)
	b = rsm.AppendString(b, t.Note)
	b = binary.AppendUvarint(b, t.Seq)
	return append(b, byte(t.State))
}

func readTransfer(r *rsm.Reader) Transfer {
	t := Transfer{ID: r.String(), Debit: r.String(), Credit: r.String(), Amount: r.Uvarint()}
	t.Flags = TransferFlags(r.Byte())
	t.PendingID, t.Note = r.String(), r.String()
	t.Seq = r.Uvarint()
	t.State = State(r.Byte())
	return t
}

func boolByte(v bool) byte {
	if v {
		return 1
	}
	return 0
}

// Validate rejects a command no client may send: one that does not decode,
// or whose IDs, notes and sizes break the limits. A write it accepts may
// still fail, with a code for each event.
func Validate(read bool, cmd []byte) error {
	if read {
		q, err := DecodeQuery(cmd)
		if err != nil {
			return err
		}
		for _, id := range q.IDs {
			if !ValidID(id) {
				return fmt.Errorf("ledger: invalid ID %q", id)
			}
		}
		if len(q.Prefix) > MaxID || len(q.After) > MaxID {
			return errors.New("ledger: prefix or cursor too long")
		}
		return nil
	}
	events, err := DecodeEvents(cmd)
	if err != nil {
		return err
	}
	for _, e := range events {
		for _, s := range []string{e.Account.ID, e.Transfer.ID, e.Transfer.Debit, e.Transfer.Credit,
			e.Transfer.PendingID, e.Transfer.Note, e.Prefix} {
			if len(s) > MaxID {
				return errors.New("ledger: field too long")
			}
		}
	}
	return nil
}

// ValidID reports whether id can name an account or a transfer: 1 to MaxID
// letters, digits and the characters _ - . :
func ValidID(id string) bool {
	if id == "" || len(id) > MaxID {
		return false
	}
	for i := range len(id) {
		switch c := id[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '_', c == '-', c == '.', c == ':':
		default:
			return false
		}
	}
	return true
}
