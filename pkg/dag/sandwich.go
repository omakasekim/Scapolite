package dag

import (
	"fmt"
	"math/big"
	"sort"

	"github.com/omakasekim/Scapolite/pkg/evm"
)

// maxListedVictims is how many victims a sandwich alert lists at most, apart from
// victims that no earlier alert names: those are always listed.
const maxListedVictims = 16

// sandwichScan finds sandwiches: a sender writes a slot, others write it with the same or
// a lower tip, and the sender writes it again.
//
// One transaction can be the victim of every other sender and of every earlier write of
// that sender, so single sandwiches grow with the square of the pool or faster. The scan
// reports one alert for a front-run and a back-run on a slot, and counts what the alert
// stands for. Its memory grows with the number of writes.
//
// Transactions are numbered by their position in the DAG order.
type sandwichScan struct {
	txs   []*evm.Transaction
	index map[string]int // hash -> number
	tips  []*big.Int
	ranks []int // order of tips, equal for equal tips

	slots   []sandwichSlot
	writes  [][]slotWrite       // of every transaction, in slot order
	between map[[2]int]struct{} // victim and back-run that are neighbours on a slot

	named    []bool // victims that an alert names
	victimOf []int  // last back-run that a transaction was a victim of
	seen     []int  // last pair of front-run and back-run that was reported around it
	pairs    int
	alerts   []MEVAlert
}

type sandwichSlot struct {
	key     string
	writers []int
	senders map[string]*slotSender
}

type slotWrite struct{ slot, at int }

// slotSender holds the writes of one sender to one slot so far.
type slotSender struct {
	last  int   // place of the latest write among the slot's writers
	top   int   // place of the latest write with the highest tip
	ranks []int // ranks of all tips, sorted
}

// sandwichLegs are a front-run on a slot and its possible victims: of the writers listed,
// those whose tip is ranked above min and up to max.
type sandwichLegs struct {
	front    int
	key      string
	victims  []int
	min, max int
	ranks    []int
}

func newSandwichScan(d *ConflictDAG, keys []string, slotWriters map[string][]*evm.Transaction) *sandwichScan {
	s := &sandwichScan{
		index:   make(map[string]int, len(d.Order)),
		between: make(map[[2]int]struct{}),
	}
	for _, hash := range d.Order {
		if tx := d.Transactions[hash]; tx != nil {
			s.index[hash] = len(s.txs)
			s.txs = append(s.txs, tx)
			s.tips = append(s.tips, tx.EffectiveGasTip())
		}
	}
	byTip := make([]int, len(s.txs))
	for i := range byTip {
		byTip[i] = i
	}
	sort.Slice(byTip, func(i, j int) bool { return s.tips[byTip[i]].Cmp(s.tips[byTip[j]]) < 0 })
	s.ranks = make([]int, len(s.txs))
	for i := 1; i < len(byTip); i++ {
		s.ranks[byTip[i]] = s.ranks[byTip[i-1]]
		if s.tips[byTip[i]].Cmp(s.tips[byTip[i-1]]) != 0 {
			s.ranks[byTip[i]]++
		}
	}

	s.writes = make([][]slotWrite, len(s.txs))
	for _, key := range keys {
		if len(slotWriters[key]) < 3 {
			continue
		}
		slot := sandwichSlot{key: key, senders: make(map[string]*slotSender)}
		for at, tx := range slotWriters[key] {
			i := s.index[tx.Hash]
			slot.writers = append(slot.writers, i)
			s.writes[i] = append(s.writes[i], slotWrite{len(s.slots), at})
		}
		s.slots = append(s.slots, slot)
	}

	s.named = make([]bool, len(s.txs))
	s.seen = make([]int, len(s.txs))
	s.victimOf = make([]int, len(s.txs))
	for i := range s.victimOf {
		s.victimOf[i] = -1
	}
	return s
}

// run tries every transaction as a back-run and returns the alerts.
func (s *sandwichScan) run() []MEVAlert {
	for back := range s.txs {
		s.scanBackrun(back)
		for _, w := range s.writes[back] {
			s.addWrite(back, w)
		}
	}
	return s.alerts
}

func (s *sandwichScan) addWrite(tx int, w slotWrite) {
	slot := &s.slots[w.slot]
	sender := slot.senders[s.txs[tx].From]
	if sender == nil {
		sender = &slotSender{top: w.at}
		slot.senders[s.txs[tx].From] = sender
	}
	sender.last = w.at
	if s.ranks[tx] >= s.ranks[slot.writers[sender.top]] {
		sender.top = w.at
	}
	i := sort.SearchInts(sender.ranks, s.ranks[tx])
	sender.ranks = append(sender.ranks, 0)
	copy(sender.ranks[i+1:], sender.ranks[i:])
	sender.ranks[i] = s.ranks[tx]
}

// scanBackrun reports the sandwiches that end with the transaction back. Its victims on a
// slot are the writers since the sender's last write there. That write is the front-run
// where it outbids the victim, else the sender's highest bid before it is.
func (s *sandwichScan) scanBackrun(back int) {
	var found []sandwichLegs
	for _, w := range s.writes[back] {
		slot := &s.slots[w.slot]
		sender := slot.senders[s.txs[back].From]
		if sender == nil || sender.last == w.at-1 {
			continue
		}
		near, top := slot.writers[sender.last], slot.writers[sender.top]
		legs := sandwichLegs{front: near, key: slot.key, victims: slot.writers[sender.last+1 : w.at], min: -1, max: s.ranks[near], ranks: sender.ranks}
		found = append(found, legs)
		if s.ranks[top] > s.ranks[near] {
			legs.front, legs.min, legs.max = top, s.ranks[near], s.ranks[top]
			found = append(found, legs)
		}
	}
	// Sandwiches that several slots show are reported once, for the first of these slots.
	sort.SliceStable(found, func(i, j int) bool { return found[i].front < found[j].front })
	for i, legs := range found {
		if i == 0 || legs.front != found[i-1].front {
			s.pairs++
		}
		s.report(legs, back)
	}
	for _, w := range s.writes[back] {
		if w.at == 0 {
			continue
		}
		if before := s.slots[w.slot].writers[w.at-1]; s.victimOf[before] == back {
			s.between[[2]int{before, back}] = struct{}{}
		}
	}
}

func (s *sandwichScan) report(legs sandwichLegs, back int) {
	first, count, sandwiches := -1, 0, 0
	var victims []string
	for _, v := range legs.victims {
		if s.ranks[v] <= legs.min || s.ranks[v] > legs.max {
			continue
		}
		s.victimOf[v] = back
		if s.seen[v] == s.pairs {
			continue
		}
		s.seen[v] = s.pairs
		if count == 0 {
			first = v
		}
		count++
		sandwiches += len(legs.ranks) - sort.SearchInts(legs.ranks, s.ranks[v])
		if count <= maxListedVictims || !s.named[v] {
			s.named[v] = true
			victims = append(victims, s.txs[v].Hash)
		}
	}
	if count == 0 {
		return
	}
	txA, txB, txC := s.txs[legs.front], s.txs[first], s.txs[back]
	description := fmt.Sprintf("Sandwich attack detected on %s: attacker (%s) front-ran victim (%s) with tip %s vs %s, then back-ran with %s",
		legs.key, shortAddr(txA.From), shortAddr(txB.From), s.tips[legs.front].String(), s.tips[first].String(), shortHash(txC.Hash))
	if count > 1 {
		description += fmt.Sprintf("; %d victims in this sandwich, %d listed", count, len(victims))
	}
	if sandwiches > count {
		description += fmt.Sprintf("; %d sandwiches with the attacker's earlier front-runs", sandwiches)
	}
	s.alerts = append(s.alerts, MEVAlert{
		Type:          MEVSandwich,
		Severity:      "HIGH",
		TxHashes:      []string{txA.Hash, txB.Hash, txC.Hash},
		ConflictedKey: legs.key,
		Description:   description,
		Victims:       victims,
		VictimCount:   count,
		SandwichCount: sandwiches,
	})
}

// isVictimAndBackrun reports whether b, the writer after a on some slot, is the back-run
// of a sandwich around a.
func (s *sandwichScan) isVictimAndBackrun(a, b *evm.Transaction) bool {
	_, found := s.between[[2]int{s.index[a.Hash], s.index[b.Hash]}]
	return found
}
