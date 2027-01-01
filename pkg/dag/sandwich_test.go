package dag

import (
	"fmt"
	"math/big"
	"math/rand"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/omakasekim/Scapolite/pkg/evm"
)

// writersPool builds a pool from "sender tip slot..." lines. Transaction i is hashed "ti".
func writersPool(lines ...string) *ConflictDAG {
	nonces := map[string]uint64{}
	var txs []*evm.Transaction
	for i, line := range lines {
		f := strings.Fields(line)
		var tip int64
		fmt.Sscan(f[1], &tip)
		tx := evm.NewValueTransaction(fmt.Sprintf("t%d", i), f[0], "0xc", nonces[f[0]], nil, big.NewInt(tip), big.NewInt(tip), 50_000, nil, nil)
		nonces[f[0]]++
		tx.WriteSlots = map[string][]string{"0xc": f[2:]}
		tx.DeriveStateAccess()
		txs = append(txs, tx)
	}
	return NewConflictDAG(txs)
}

func sandwichesOf(d *ConflictDAG) []MEVAlert {
	var out []MEVAlert
	for _, a := range NewMEVDetector(d).DetectThreats() {
		if a.Type == MEVSandwich {
			out = append(out, a)
		}
	}
	return out
}

// sandwichTriples lists every front-run, victim and back-run on every slot by trying all
// triples: the back-run is the sender's first write after the victim.
func sandwichTriples(d *ConflictDAG) map[string][][3]int {
	writes := func(i int, key string) bool {
		_, ok := d.Transactions[d.Order[i]].WriteSet[key]
		return ok
	}
	keys := map[string]bool{}
	for _, h := range d.Order {
		for key := range d.Transactions[h].WriteSet {
			if !evm.IsBalanceKey(key) {
				keys[key] = true
			}
		}
	}
	tx := func(i int) *evm.Transaction { return d.Transactions[d.Order[i]] }
	out := map[string][][3]int{}
	for key := range keys {
		for a := range d.Order {
			for b := a + 1; b < len(d.Order); b++ {
				if !writes(a, key) || !writes(b, key) || tx(a).From == tx(b).From || tx(a).EffectiveGasTip().Cmp(tx(b).EffectiveGasTip()) < 0 {
					continue
				}
				for c := b + 1; c < len(d.Order); c++ {
					if writes(c, key) && tx(c).From == tx(a).From {
						out[key] = append(out[key], [3]int{a, b, c})
						break
					}
				}
			}
		}
	}
	return out
}

// expectedSandwiches groups the triples by the rules of the detector: the front-run is the
// sender's nearest write before the victim if that outbids it, else the sender's latest
// highest bid, and a front-run, victim and back-run count for the first slot that shows them.
func expectedSandwiches(d *ConflictDAG, triples map[string][][3]int) map[string]MEVAlert {
	tx := func(i int) *evm.Transaction { return d.Transactions[d.Order[i]] }
	keys := make([]string, 0, len(triples))
	for key := range triples {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := map[string]MEVAlert{}
	reported := map[[3]int]bool{}
	for _, key := range keys {
		fronts := map[[2]int][]int{} // victim and back-run -> front-runs
		var around [][2]int
		for _, tr := range triples[key] {
			pair := [2]int{tr[1], tr[2]}
			if fronts[pair] == nil {
				around = append(around, pair)
			}
			fronts[pair] = append(fronts[pair], tr[0])
		}
		sort.Slice(around, func(i, j int) bool { return around[i][0] < around[j][0] })
		for _, pair := range around {
			nearest := -1
			for i := 0; i < pair[0]; i++ {
				if _, ok := tx(i).WriteSet[key]; ok && tx(i).From == tx(pair[1]).From {
					nearest = i
				}
			}
			front := fronts[pair][0]
			for _, f := range fronts[pair] {
				if tx(f).EffectiveGasTip().Cmp(tx(front).EffectiveGasTip()) >= 0 {
					front = f
				}
			}
			if last := fronts[pair][len(fronts[pair])-1]; last == nearest {
				front = nearest
			}
			if reported[[3]int{front, pair[0], pair[1]}] {
				continue
			}
			reported[[3]int{front, pair[0], pair[1]}] = true
			id := fmt.Sprint(key, front, pair[1])
			a := out[id]
			if a.VictimCount == 0 {
				a.TxHashes = []string{d.Order[front], d.Order[pair[0]], d.Order[pair[1]]}
			}
			a.Victims = append(a.Victims, d.Order[pair[0]])
			a.VictimCount++
			a.SandwichCount += len(fronts[pair])
			out[id] = a
		}
	}
	return out
}

func TestSandwichAlertsCoverEveryTriple(t *testing.T) {
	backruns := 0
	for seed := int64(0); seed < 1500; seed++ {
		rng := rand.New(rand.NewSource(seed))
		lines := make([]string, 3+rng.Intn(40))
		senders, tips, slots := 2+rng.Intn(5), 1+rng.Intn(6), 1+rng.Intn(3)
		for i := range lines {
			lines[i] = fmt.Sprintf("0xa%d %d", rng.Intn(senders), 1+rng.Intn(tips))
			for s := 0; s < slots; s++ {
				if s == 0 || rng.Intn(4) > 0 {
					lines[i] += fmt.Sprintf(" amm:%d", s+1)
				}
			}
		}
		d := writersPool(lines...)
		at := map[string]int{}
		for i, h := range d.Order {
			at[h] = i
		}
		triples := sandwichTriples(d)
		want := expectedSandwiches(d, triples)

		named, sandwiched := map[string]bool{}, map[string]bool{}
		neighbours := map[[2]string]bool{}
		for _, list := range triples {
			for _, tr := range list {
				sandwiched[d.Order[tr[1]]] = true
				neighbours[[2]string{d.Order[tr[1]], d.Order[tr[2]]}] = true
			}
		}
		for _, a := range NewMEVDetector(d).DetectThreats() {
			switch a.Type {
			case MEVBackrun:
				backruns++
				if neighbours[[2]string{a.TxHashes[0], a.TxHashes[1]}] {
					t.Fatalf("seed %d: back-run of a sandwich reported again: %+v", seed, a)
				}
			case MEVSandwich:
				id := fmt.Sprint(a.ConflictedKey, at[a.TxHashes[0]], at[a.TxHashes[2]])
				w := want[id]
				delete(want, id)
				if !reflect.DeepEqual(a.TxHashes, w.TxHashes) || a.VictimCount != w.VictimCount || a.SandwichCount != w.SandwichCount ||
					w.VictimCount <= maxListedVictims && !reflect.DeepEqual(a.Victims, w.Victims) {
					t.Fatalf("seed %d: alert %+v, want %+v\n%s", seed, a, w, strings.Join(lines, "\n"))
				}
				for _, h := range a.Victims {
					named[h] = true
				}
			}
		}
		if len(want) > 0 {
			t.Fatalf("seed %d: not reported: %+v\n%s", seed, want, strings.Join(lines, "\n"))
		}
		if !reflect.DeepEqual(named, sandwiched) {
			t.Fatalf("seed %d: named victims %v, want %v", seed, named, sandwiched)
		}
	}
	if backruns == 0 {
		t.Error("no pool had a back-run outside a sandwich")
	}
}

func TestSandwichAlertSaysWhatItGroups(t *testing.T) {
	single := sandwichesOf(writersPool("0xa 9 0x1", "0xb 5 0x1", "0xa 5 0x1"))
	if len(single) != 1 || single[0].VictimCount != 1 || single[0].SandwichCount != 1 || strings.Contains(single[0].Description, ";") {
		t.Errorf("plain sandwich: %+v", single)
	}

	// The second front-run is too cheap for the victim with tip 7, so the first one counts there.
	two := sandwichesOf(writersPool("0xa 9 0x1", "0xa 6 0x1", "0xb 5 0x1", "0xd 7 0x1", "0xe 20 0x1", "0xa 5 0x1"))
	if len(two) != 2 ||
		!reflect.DeepEqual(two[0].TxHashes, []string{"t0", "t3", "t5"}) || two[0].SandwichCount != 1 ||
		!reflect.DeepEqual(two[1].TxHashes, []string{"t1", "t2", "t5"}) || two[1].SandwichCount != 2 ||
		!strings.Contains(two[1].Description, "2 sandwiches with the attacker's earlier front-runs") {
		t.Errorf("two front-runs: %+v", two)
	}

	// Two attackers around the same 40 victims, each also a victim of the other. The counts
	// stay whole, the second list is short, and the second slot adds no alert.
	lines := []string{"0xa 9 0x1 0x2", "0xb 9 0x1 0x2"}
	for i := 0; i < 40; i++ {
		lines = append(lines, fmt.Sprintf("0xd%d 5 0x1 0x2", i))
	}
	lines = append(lines, "0xa 5 0x1 0x2", "0xb 5 0x1 0x2")
	wide := sandwichesOf(writersPool(lines...))
	if len(wide) != 2 {
		t.Fatalf("two attackers on two slots that change together: %d alerts %+v", len(wide), wide)
	}
	for i, listed := range []int{41, maxListedVictims + 1} {
		a := wide[i]
		want := fmt.Sprintf("41 victims in this sandwich, %d listed", listed)
		if a.VictimCount != 41 || len(a.Victims) != listed || !strings.Contains(a.Description, want) {
			t.Errorf("alert %+v, want %s", a, want)
		}
	}
}

func TestSandwichAlertsStayLinear(t *testing.T) {
	random := make([]string, 5000)
	rng := rand.New(rand.NewSource(1))
	for i := range random {
		random[i] = fmt.Sprintf("0x%x %d 0x1", 0xa000+rng.Intn(500), 1+rng.Intn(1_000_000))
	}
	// Every sender's two writes enclose 2,500 writes of others.
	nested := make([]string, 5000)
	for i := range nested {
		nested[i] = fmt.Sprintf("0x%x 5 0x1", 0xa000+i%2500)
	}
	// Transactions that share most of their slots show the same sandwiches on all of them.
	slots := make([]string, 200)
	for i := range slots {
		slots[i] = fmt.Sprintf("0x%x %d", 0xa000+rng.Intn(50), 1+rng.Intn(1000))
		for s := 0; s < 300; s++ {
			if rng.Intn(10) > 0 {
				slots[i] += fmt.Sprintf(" 0x%x", s)
			}
		}
	}
	shown := map[string]bool{}
	for _, a := range sandwichesOf(writersPool(slots...)) {
		for _, v := range a.Victims {
			id := fmt.Sprint(a.TxHashes[0], v, a.TxHashes[2])
			if shown[id] {
				t.Fatalf("%s is reported on two slots", id)
			}
			shown[id] = true
		}
	}
	for name, lines := range map[string][]string{"random": random, "nested": nested} {
		d := writersPool(lines...)
		start := time.Now()
		alerts := sandwichesOf(d)
		if elapsed := time.Since(start); elapsed > 20*time.Second {
			t.Errorf("%s: detection took %s", name, elapsed)
		}
		listed := 0
		for _, a := range alerts {
			listed += len(a.Victims)
		}
		if len(alerts) == 0 || len(alerts) > 2*len(lines) || listed > maxListedVictims*len(alerts)+len(lines) {
			t.Errorf("%s: %d alerts list %d victims", name, len(alerts), listed)
		}
	}
}
