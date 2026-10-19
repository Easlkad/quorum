package ledger_test

import (
	"fmt"
	"math/rand/v2"
	"strings"

	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/ledger"
	"github.com/Easlkad/quorum/rsm"
)

// genAccounts are the accounts generated operations use: an unlimited
// bank, two balances that cannot go negative and a debit-normal loan.
var genAccounts = []ledger.Account{
	{ID: "bank"}, {ID: "cust", Flags: credit}, {ID: "shop", Flags: credit}, {ID: "fee"}, {ID: "loan", Flags: debit},
}

// Gen draws random ledger operations, a sim.Workload. It remembers the
// pending transfers it asked for, so later ones post and void them, and
// reuses a few IDs, so some events repeat or conflict with earlier ones.
type Gen struct {
	pending []string
}

func NewGen() *Gen { return &Gen{} }

func (*Gen) Machine() rsm.Machine { return ledger.NewStore() }

// Next draws a read four times in ten, otherwise a batch of mostly one
// event, sometimes two or three.
func (g *Gen) Next(rng *rand.Rand, client, seq uint64) sim.Call {
	if rng.IntN(10) < 4 {
		return sim.Call{Read: true, Cmd: ledger.EncodeQuery(g.query(rng))}
	}
	n := 1
	if rng.IntN(3) == 0 {
		n += 1 + rng.IntN(2)
	}
	events := make([]ledger.Event, n)
	for i := range events {
		events[i] = g.event(rng, fmt.Sprintf("t%d.%d.%d", client, seq, i))
	}
	return sim.Call{Cmd: ledger.EncodeEvents(events...)}
}

func (g *Gen) query(rng *rand.Rand) ledger.Query {
	switch rng.IntN(4) {
	case 0:
		ids := make([]string, len(genAccounts))
		for i, a := range genAccounts {
			ids[i] = a.ID
		}
		return ledger.Query{Kind: ledger.LookupAccounts, IDs: ids}
	case 1:
		return ledger.Query{Kind: ledger.Totals}
	case 2:
		return ledger.Query{Kind: ledger.ListTransfers, OpenOnly: true, Limit: 3}
	}
	return ledger.Query{Kind: ledger.LookupTransfers, IDs: []string{g.pick(rng), g.pick(rng)}}
}

func (g *Gen) event(rng *rand.Rand, id string) ledger.Event {
	account := func() string { return genAccounts[rng.IntN(len(genAccounts))].ID }
	transfer := func(id string, f ledger.TransferFlags) ledger.Event {
		t := ledger.Transfer{ID: id, Debit: account(), Credit: account(), Amount: 1 + uint64(rng.IntN(100)), Flags: f}
		if rng.IntN(3) == 0 {
			t.Debit, t.Credit = "bank", "cust" // keep the customer funded
		}
		return ledger.Event{Kind: ledger.CreateTransfer, Transfer: t}
	}
	switch r := rng.IntN(20); {
	case r < 2:
		a := genAccounts[rng.IntN(len(genAccounts))]
		if rng.IntN(5) == 0 {
			a.Flags ^= credit
		}
		return ledger.Event{Kind: ledger.CreateAccount, Account: a}
	case r < 8:
		return transfer(id, 0)
	case r < 12:
		g.pending = append(g.pending, id)
		return transfer(id, ledger.Pending)
	case r < 17:
		f := ledger.PostPending
		if rng.IntN(3) == 0 {
			f = ledger.VoidPending
		}
		return ledger.Event{Kind: ledger.CreateTransfer, Transfer: ledger.Transfer{ID: id, PendingID: g.pick(rng), Flags: f}}
	case r < 19:
		return transfer(fmt.Sprintf("r%d", rng.IntN(8)), ledger.TransferFlags(rng.IntN(2)))
	}
	return ledger.Event{Kind: ledger.Purge, Prefix: fmt.Sprintf("t%d.", 1+rng.IntN(5))}
}

// pick returns one of the latest pending transfers asked for, or an ID
// that names none.
func (g *Gen) pick(rng *rand.Rand) string {
	if len(g.pending) == 0 || rng.IntN(10) == 0 {
		return "none"
	}
	return g.pending[max(0, len(g.pending)-1-rng.IntN(8))]
}

func (*Gen) Describe(c sim.Call, result []byte) string {
	if c.Read {
		q, err := ledger.DecodeQuery(c.Cmd)
		if err != nil {
			return "malformed query"
		}
		if result == nil {
			return fmt.Sprintf("query%d", q.Kind)
		}
		a, err := ledger.DecodeAnswer(result)
		if err != nil {
			return "malformed answer"
		}
		return fmt.Sprintf("%d accounts, %d transfers, %+v", len(a.Accounts), len(a.Transfers), a.Sums)
	}
	if result != nil {
		return fmt.Sprint(ledger.DecodeCodes(result))
	}
	events, err := ledger.DecodeEvents(c.Cmd)
	if err != nil {
		return "malformed batch"
	}
	var b strings.Builder
	for i, e := range events {
		if i > 0 {
			b.WriteString("; ")
		}
		switch t := e.Transfer; e.Kind {
		case ledger.CreateAccount:
			fmt.Fprintf(&b, "account %s/%d", e.Account.ID, e.Account.Flags)
		case ledger.CreateTransfer:
			fmt.Fprintf(&b, "%s %s→%s %d f%d %s", t.ID, t.Debit, t.Credit, t.Amount, t.Flags, t.PendingID)
		case ledger.Purge:
			fmt.Fprintf(&b, "purge %s", e.Prefix)
		}
	}
	return b.String()
}
