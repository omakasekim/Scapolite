package dag

import (
	"fmt"
	"math/big"
	"testing"
)

// hotSlotMempool models a popular contract: one transaction writes a slot that
// every later transaction reads (a price oracle or totalSupply), from distinct senders.
func hotSlotMempool(n int) []*Transaction {
	txs := make([]*Transaction, n)
	for i := range txs {
		tx := &Transaction{
			Hash:  fmt.Sprintf("0x%064x", i),
			From:  fmt.Sprintf("0x%040x", i+1),
			To:    "0xoracle",
			Nonce: 0,
		}
		if i == 0 {
			tx.WriteSlots = map[string][]string{"0xoracle": {"price"}}
		} else {
			tx.ReadSlots = map[string][]string{"0xoracle": {"price"}}
			tx.WriteSlots = map[string][]string{fmt.Sprintf("0xuser%d", i): {"pos"}}
		}
		txs[i] = tx
	}
	return txs
}

func BenchmarkBuildGraph_HotSlot5000Tx(b *testing.B) {
	txs := hotSlotMempool(5000)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sched := NewScheduler("deep")
		for _, tx := range txs {
			sched.AddTransaction(tx)
		}
		if r := sched.BuildGraph(); r.CyclesDetected {
			b.Fatal("cycle")
		}
	}
}

// BenchmarkBuildGraph_HotRecipient5000Tx: 5000 senders pay one exchange deposit address.
func BenchmarkBuildGraph_HotRecipient5000Tx(b *testing.B) {
	txs := make([]*Transaction, 5000)
	for i := range txs {
		txs[i] = &Transaction{
			Hash:  fmt.Sprintf("0x%064x", i),
			From:  fmt.Sprintf("0x%040x", i+1),
			To:    "0x00000000000000000000000000000000000000ee",
			Value: big.NewInt(int64(1000 + i)),
		}
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sched := NewScheduler("deep")
		for _, tx := range txs {
			sched.AddTransaction(tx)
		}
		if r := sched.BuildGraph(); r.CyclesDetected {
			b.Fatal("cycle")
		}
	}
}
