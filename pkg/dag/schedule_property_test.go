package dag

import (
	"fmt"
	"strings"
	"testing"
)

// FuzzWaveScheduleRespectsConflicts builds random mempools from the fuzz input
// and checks the schedule against an independent O(n^2) oracle: whenever two
// transactions touch a common storage slot and at least one writes it, or they
// share a sender, the later one in canonical order must run in a later wave.
// Every transaction must be scheduled exactly once.
func FuzzWaveScheduleRespectsConflicts(f *testing.F) {
	f.Add([]byte{3, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99})
	f.Add([]byte("scapolite deep slot schedule seed with many bytes to spread over txs"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 2 {
			return
		}
		for _, mode := range []string{"deep", "fast"} {
			s := NewScheduler(mode)
			n := 1 + int(data[0])%24
			var txs []*Transaction
			for i := 0; i < n; i++ {
				b := func(k int) byte { return data[(1+i*5+k)%len(data)] }
				tx := &Transaction{
					Hash:       fmt.Sprintf("0x%04x", i),
					From:       fmt.Sprintf("0xsender%d", b(0)%5),
					To:         fmt.Sprintf("0xc%d", b(1)%3),
					Nonce:      uint64(b(2) % 4),
					ReadSlots:  map[string][]string{},
					WriteSlots: map[string][]string{},
				}
				if i%3 == 0 {
					tx.From = strings.ToUpper(tx.From[:2]) + tx.From[2:] // mixed case sender
				}
				for k := 0; k < 3; k++ {
					v := b(3+k%2) >> (k * 2)
					contract := fmt.Sprintf("0xc%d", v%3)
					slot := fmt.Sprintf("s%d", (v>>2)%4)
					if v&0x80 != 0 || k == 2 && v&1 == 1 {
						tx.WriteSlots[contract] = append(tx.WriteSlots[contract], slot)
					} else {
						tx.ReadSlots[contract] = append(tx.ReadSlots[contract], slot)
					}
				}
				txs = append(txs, tx)
				s.AddTransaction(tx)
			}
			report := s.BuildGraph()
			if report.CyclesDetected {
				t.Fatalf("%s: cycle reported for a mempool with a canonical order", mode)
			}
			waves, err := s.ComputeParallelWaves()
			if err != nil {
				t.Fatalf("%s: %v", mode, err)
			}
			waveOf := map[string]int{}
			for w, wave := range waves {
				for _, tx := range wave {
					if _, dup := waveOf[tx.Hash]; dup {
						t.Fatalf("%s: %s scheduled twice", mode, tx.Hash)
					}
					waveOf[tx.Hash] = w
				}
			}
			if len(waveOf) != len(txs) {
				t.Fatalf("%s: scheduled %d of %d transactions", mode, len(waveOf), len(txs))
			}
			ordered := s.ordered
			for i := 0; i < len(ordered); i++ {
				for j := i + 1; j < len(ordered); j++ {
					a, c := ordered[i], ordered[j]
					why := conflictOracle(mode, a, c)
					if why != "" && waveOf[a.Hash] >= waveOf[c.Hash] {
						t.Fatalf("%s: %s (wave %d) and %s (wave %d) conflict on %s but are not ordered",
							mode, a.Hash, waveOf[a.Hash], c.Hash, waveOf[c.Hash], why)
					}
				}
			}
		}
	})
}

func conflictOracle(mode string, a, b *Transaction) string {
	if strings.EqualFold(a.From, b.From) {
		return "sender"
	}
	if mode == "fast" {
		if a.To != "" && strings.EqualFold(a.To, b.To) {
			return "contract " + a.To
		}
		// Whatever deep mode orders by slot, fast mode must order by contract.
	}
	ra, wa := extractSlotSets(a)
	rb, wb := extractSlotSets(b)
	for k := range wa {
		if _, ok := rb[k]; ok {
			return k
		}
		if _, ok := wb[k]; ok {
			return k
		}
	}
	for k := range ra {
		if _, ok := wb[k]; ok {
			return k
		}
	}
	return ""
}
