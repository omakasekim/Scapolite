package dag

import (
	"errors"
	"fmt"
	"io"
	"math/big"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/omakasekim/Scapolite/pkg/evm"
)

func waveIndex(t *testing.T, mode, pool string) map[string]int {
	t.Helper()
	txs, err := IngestEVMMempoolJSON(strings.NewReader(pool))
	if err != nil {
		t.Fatal(err)
	}
	waves, err := NewConflictDAGWithMode(txs, mode).PartitionWaves()
	if err != nil {
		t.Fatal(err)
	}
	at := map[string]int{}
	for i, w := range waves {
		for _, h := range w.Transactions {
			at[h] = i
		}
	}
	return at
}

const (
	addrA = "0x1111111111111111111111111111111111111111"
	addrB = "0x2222222222222222222222222222222222222222"
	addrC = "0x3333333333333333333333333333333333333333"
	token = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
)

// Each pool holds two transactions, 0x1 then 0x2, of different senders.
func TestConflictingPairsAreOrdered(t *testing.T) {
	transfer := "0xa9059cbb" + strings.Repeat("0", 24) + addrC[2:] + strings.Repeat("0", 63) + "1"
	tests := []struct{ name, first, second, modes string }{
		{"unknown call then token transfer",
			`"to":"` + token + `","data":"0xdeadbeef"`,
			`"to":"` + token + `","data":"` + transfer + `"`, "deep fast"},
		{"token transfer then unknown call",
			`"to":"` + token + `","data":"` + transfer + `"`,
			`"to":"` + token + `","data":"0xdeadbeef"`, "deep fast"},
		{"unknown call and explicit slots",
			`"to":"` + token + `","data":"0xdeadbeef"`,
			`"to":"` + addrC + `","read_slots":{"` + token + `":["0x5"]}`, "deep fast"},
		{"fallback call and unknown call",
			`"to":"` + token + `","data":"0x01"`,
			`"to":"` + token + `","data":"0xdeadbeef"`, "deep fast"},
		{"one slot spelled in two ways",
			`"to":"` + token + `","write_slots":{"` + token + `":["0x1"]}`,
			`"to":"` + token + `","read_slots":{"` + token + `":["0x` + strings.Repeat("0", 62) + `01"]}`, "deep fast"},
		{"address without prefix",
			`"to":"` + token + `","write_slots":{"` + token + `":["0x1"]}`,
			`"to":"` + token + `","read_slots":{"` + strings.ToUpper(token[2:]) + `":["0x1"]}`, "deep fast"},
		{"slots of a contract behind two routers",
			`"to":"` + addrA + `","write_slots":{"` + token + `":["0x1"]}`,
			`"to":"` + addrB + `","write_slots":{"` + token + `":["0x1"]}`, "deep fast"},
		{"access lists behind two routers",
			`"to":"` + addrA + `","accessList":[{"address":"` + token + `","storageKeys":["0x1"]}]`,
			`"to":"` + addrB + `","accessList":[{"address":"` + token + `","storageKeys":["0x1"]}]`, "deep fast"},
		{"credit pays for an EIP-1559 fee",
			`"to":"` + addrB + `","value":"0x5"`,
			`"to":"` + addrC + `","maxFeePerGas":"0x77359400"`, "deep fast"},
	}
	for _, tt := range tests {
		for _, mode := range strings.Fields(tt.modes) {
			pool := `[{"hash":"0x1","from":"` + addrA + `","nonce":0,` + tt.first + `},{"hash":"0x2","from":"` + addrB + `","nonce":0,` + tt.second + `}]`
			if at := waveIndex(t, mode, pool); at["0x1"] >= at["0x2"] {
				t.Errorf("%s (%s): waves %v", tt.name, mode, at)
			}
		}
	}
}

func TestCallsStayParallelNextToAnOpaqueCall(t *testing.T) {
	pool := `[
	 {"hash":"0x1","from":"0xa1","to":"0xc","write_slots":{"0xc":["0x1"]}},
	 {"hash":"0x2","from":"0xa2","to":"0xc","write_slots":{"0xc":["0x2"]}},
	 {"hash":"0x3","from":"0xa3","to":"0xc","data":"0xdeadbeef"},
	 {"hash":"0x4","from":"0xa4","to":"0xc","write_slots":{"0xc":["0x1"]}},
	 {"hash":"0x5","from":"0xa5","to":"0xc","write_slots":{"0xc":["0x2"]}}]`
	want := map[string]int{"0x1": 0, "0x2": 0, "0x3": 1, "0x4": 2, "0x5": 2}
	if got := waveIndex(t, "deep", pool); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("waves %v, want %v", got, want)
	}
}

func TestRawTransactionWithCalldataIsNotIndependent(t *testing.T) {
	s := NewScheduler("deep")
	for i := 0; i < 2; i++ {
		s.AddTransaction(&Transaction{Hash: fmt.Sprint(i), From: fmt.Sprintf("0xa%d", i), To: "0xc", Data: []byte{1, 2, 3, 4}})
	}
	if waves, err := s.ComputeParallelWaves(); err != nil || len(waves) != 2 {
		t.Errorf("%d waves, %v; want 2", len(waves), err)
	}
}

func TestLateTransactionsAndExplicitEdgesSurvive(t *testing.T) {
	s := NewScheduler("deep")
	add := func(h string) { s.AddTransaction(&Transaction{Hash: h, From: "0xf" + h, To: "0xe" + h}) }
	add("a")
	s.BuildGraph()
	add("b")
	if err := s.AddExplicitDependency("b", "a", DepReadWrite, "builder"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		got, err := s.TopologicalSort()
		if err != nil || len(got) != 2 || got[0].Hash != "b" {
			t.Fatalf("round %d: %v, %v; want b before a", i, got, err)
		}
		if _, err := s.Analyze(2, 0); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReplacementWithoutHashIsKept(t *testing.T) {
	txs, err := IngestEVMMempoolJSON(strings.NewReader(`[{"from":"0xa","to":"0xb","nonce":1,"gasPrice":"10"},{"from":"0xa","to":"0xb","nonce":1,"gasPrice":"20"}]`))
	if err != nil {
		t.Fatal(err)
	}
	if m := NewConflictDAG(txs).Report(); m.TotalTransactions != 2 || m.NonceConflicts != 1 {
		t.Errorf("%d transactions, %d nonce conflicts; want 2 and 1", m.TotalTransactions, m.NonceConflicts)
	}
}

func TestZeroPriorityFeeIsNotTheGasPrice(t *testing.T) {
	tx := &evm.Transaction{GasPrice: big.NewInt(100), MaxPriority: big.NewInt(0)}
	if tip := tx.EffectiveGasTip(); tip.Sign() != 0 {
		t.Errorf("tip %s, want 0", tip)
	}
	if tip := (&Transaction{GasPrice: big.NewInt(100), MaxPriority: big.NewInt(0)}).EffectiveGasTip(); tip.Sign() != 0 {
		t.Errorf("tip %s, want 0", tip)
	}
}

func TestUnpaidTransferCreditsNobody(t *testing.T) {
	txs := []*evm.Transaction{
		{Hash: "0x1", From: "0xa", To: "0xb", Value: big.NewInt(100)},
		{Hash: "0x2", From: "0xb", To: "0xc", Value: big.NewInt(50)},
	}
	d := NewConflictDAGWithBalances(txs, "deep", map[string]*big.Int{"0xa": big.NewInt(1), "0xb": big.NewInt(0)})
	if v := d.BalanceViolations(); len(v) != 2 {
		t.Errorf("violations %+v, want both transactions", v)
	}
}

func TestIngestRefusesWhatItCannotMean(t *testing.T) {
	for name, in := range map[string]string{
		"empty":           ``,
		"null":            `null`,
		"null entry":      `[null]`,
		"no sender":       `[{"to":"0x1"}]`,
		"two arrays":      `[{"from":"0x1"}] [{"from":"0x2"}]`,
		"trailing text":   `[] x`,
		"257-bit value":   `[{"from":"0x1","value":"0x1` + strings.Repeat("0", 64) + `"}]`,
		"very long value": `[{"from":"0x1","value":"` + strings.Repeat("9", 1<<20) + `"}]`,
		"gas overflow":    `[{"from":"0x1","gas":"0xffffffffffffffff"}]`,
	} {
		if txs, err := IngestEVMMempoolJSON(strings.NewReader(in)); err == nil {
			t.Errorf("%s: accepted as %d transactions", name, len(txs))
		}
	}
}

func TestFailedExportKeepsTheOldFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pool.json")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := WriteFileAtomic(path, func(w io.Writer) error {
		_, _ = io.WriteString(w, "half")
		return errors.New("stop")
	})
	if got, _ := os.ReadFile(path); err == nil || string(got) != "old" {
		t.Errorf("err %v, content %q", err, got)
	}
	if err := ExportEVMMempoolFile(path, GenerateSyntheticEVMMempool(3, 1)); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Errorf("mode %v, %v; want the old mode 0600", fi.Mode(), err)
	}
	if left, _ := os.ReadDir(dir); len(left) != 1 {
		t.Errorf("temporary files left: %v", left)
	}
}

// slowSimulation is the direct form of the dispatch rule: the first free worker
// takes, among the transactions ready by then, the one with the longest chain of
// gas behind it.
func slowSimulation(s *Scheduler, workers int) uint64 {
	rem := map[string]uint64{}
	var chain func(h string) uint64
	chain = func(h string) uint64 {
		if v, ok := rem[h]; ok {
			return v
		}
		var best uint64
		for _, e := range s.adj[h] {
			best = max(best, chain(e.ToTx))
		}
		rem[h] = best + s.txMap[h].EffectiveGasLimit()
		return rem[h]
	}
	finish, done := map[string]uint64{}, map[string]bool{}
	free := make([]uint64, workers)
	for range s.ordered {
		w := 0
		for k := range free {
			if free[k] < free[w] {
				w = k
			}
		}
		start := map[string]uint64{}
		earliest := ^uint64(0)
		for _, tx := range s.ordered {
			ready := !done[tx.Hash]
			var at uint64
			for _, e := range s.revAdj[tx.Hash] {
				ready = ready && done[e.FromTx]
				at = max(at, finish[e.FromTx])
			}
			if ready {
				start[tx.Hash] = at
				earliest = min(earliest, at)
			}
		}
		clock := max(free[w], earliest)
		pick := ""
		for _, tx := range s.ordered {
			if at, ok := start[tx.Hash]; ok && at <= clock && (pick == "" || chain(tx.Hash) > chain(pick)) {
				pick = tx.Hash
			}
		}
		finish[pick] = clock + s.txMap[pick].EffectiveGasLimit()
		free[w], done[pick] = finish[pick], true
	}
	var end uint64
	for _, f := range free {
		end = max(end, f)
	}
	return end
}

func TestSimulationMatchesTheDirectRule(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for round := 0; round < 60; round++ {
		s := NewScheduler([]string{"fast", "deep"}[round%2])
		for _, tx := range GenerateSyntheticEVMMempool(5+rng.Intn(60), int64(round)) {
			s.AddEVMTransaction(tx)
		}
		workers := 1 + rng.Intn(9)
		got, err := s.SimulateWorkers(workers)
		if err != nil {
			t.Fatal(err)
		}
		if want := slowSimulation(s, workers); got.WorkStealingGas != want {
			t.Fatalf("round %d, %d workers: %d gas, want %d", round, workers, got.WorkStealingGas, want)
		}
	}
}

// Some nodes and signers write both fields and leave "data" empty.
func TestInputIsReadWhenDataIsEmpty(t *testing.T) {
	for _, data := range []string{`null`, `""`, `"0x"`} {
		pool := fmt.Sprintf(`[
			{"hash":"0x1","from":"%[1]s","to":"%[3]s","nonce":0,"data":%[4]s,"input":"0x12345678"},
			{"hash":"0x2","from":"%[2]s","to":"%[3]s","nonce":0,"data":%[4]s,"input":"0x12345678"}]`,
			addrA, addrB, addrC, data)
		txs, err := IngestEVMMempoolJSON(strings.NewReader(pool))
		if err != nil {
			t.Fatalf("data %s: %v", data, err)
		}
		waves, err := NewConflictDAG(txs).PartitionWaves()
		if err != nil || len(waves) != 2 {
			t.Errorf("data %s: two unknown calls to one contract got %d waves, %v", data, len(waves), err)
		}
	}
}

func TestLargePoolsFinish(t *testing.T) {
	start := time.Now()
	// Every sender once on one pool, with falling tips: no sandwich, many pairs.
	var swaps []*evm.Transaction
	for i := 0; i < 5000; i++ {
		swaps = append(swaps, evm.NewValueTransaction("", fmt.Sprintf("0x%040x", i+1), addrC, 0, nil,
			big.NewInt(1e9), big.NewInt(int64(10000-i)), 100_000, evm.EncodeUniswapSwap(big.NewInt(int64(i))), nil))
	}
	for _, a := range NewMEVDetector(NewConflictDAG(swaps)).DetectThreats() {
		if a.Type == MEVSandwich {
			t.Fatal("sandwich without a repeated sender")
		}
	}
	// Independent transactions, all ready at once, on far more workers than work.
	s := NewScheduler("deep")
	for i := 0; i < 20000; i++ {
		s.AddTransaction(&Transaction{Hash: fmt.Sprint(i), From: fmt.Sprint("a", i), To: fmt.Sprint("b", i)})
	}
	sim, err := s.SimulateWorkers(1 << 40)
	if err != nil || sim.WorkStealingGas != 21000 || sim.WaveBarrierGas != 21000 {
		t.Errorf("simulation %+v, %v", sim, err)
	}
	if d := time.Since(start); d > 60*time.Second {
		t.Errorf("took %s", d)
	}
}

// An unknown call may spend the balance of its contract, and a transfer to a contract
// runs its receive function.
func TestUnknownCallIsOrderedAgainstTransfersToItsContract(t *testing.T) {
	call := `"to":"` + addrC + `","data":"0xdeadbeef"`
	for _, transfer := range []string{
		`"to":"` + addrC + `","value":"0x5"`,
		`"to":"` + addrC + `"`,
		`"to":"` + addrC + `","value":"0x5","read_slots":{"` + token + `":["0x1"]}`,
	} {
		for _, pair := range [][2]string{{call, transfer}, {transfer, call}} {
			pool := `[{"hash":"0x1","from":"` + addrA + `",` + pair[0] + `},{"hash":"0x2","from":"` + addrB + `",` + pair[1] + `}]`
			if at := waveIndex(t, "deep", pool); at["0x1"] >= at["0x2"] {
				t.Errorf("%s then %s: waves %v", pair[0], pair[1], at)
			}
		}
	}
	// A footprint without the contract stays complete, and plain transfers stay parallel.
	apart := `[{"hash":"0x1","from":"` + addrA + `",` + call + `},{"hash":"0x2","from":"` + addrB + `","to":"` + addrC + `","read_slots":{"` + token + `":["0x1"]}}]`
	if at := waveIndex(t, "deep", apart); at["0x2"] != 0 {
		t.Errorf("call with its own footprint: waves %v", at)
	}
}

// The fee is found under any of its names when another one is empty.
func TestFeeIsReadWhenAnotherNameIsEmpty(t *testing.T) {
	for _, empty := range []string{`null`, `""`} {
		for _, fee := range []string{
			`"gasPrice":` + empty + `,"gas_price":"0x7"`,
			`"gasPrice":` + empty + `,"maxFeePerGas":"0x7"`,
			`"gasPrice":` + empty + `,"maxFeePerGas":` + empty + `,"max_fee_per_gas":"0x7"`,
		} {
			txs, err := IngestEVMMempoolJSON(strings.NewReader(`[{"from":"0xa","to":"0xb",` + fee + `,"maxPriorityFeePerGas":` + empty + `,"max_priority_fee_per_gas":3}]`))
			if err != nil {
				t.Fatalf("%s: %v", fee, err)
			}
			if gp, mp := txs[0].GasPrice, txs[0].MaxPriority; gp == nil || gp.Int64() != 7 || mp == nil || mp.Int64() != 3 {
				t.Errorf("%s: gas price %v, priority fee %v", fee, gp, mp)
			}
		}
	}
}
