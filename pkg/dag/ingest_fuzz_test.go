package dag

import (
	"bytes"
	"testing"
)

// FuzzIngestAndSchedule feeds hostile mempool JSON through ingestion, footprint
// derivation, graph construction, MEV detection and the JSON round trip. Nothing
// may panic, and an ingested pool must always schedule without a cycle.
func FuzzIngestAndSchedule(f *testing.F) {
	f.Add([]byte(`[{"hash":"0xaa","from":"0x1111111111111111111111111111111111111111","to":"0x2222222222222222222222222222222222222222","nonce":"0x1f","gas":"0x5208","gasPrice":"0x3b9aca00","value":"0x0","input":"0xa9059cbb000000000000000000000000333333333333333333333333333333333333333300000000000000000000000000000000000000000000000000000000000003e8"}]`))
	f.Add([]byte(`[{"hash":"0x1","from":"0xa","to":"0xb","nonce":0,"read_slots":{"0xb":["s1"]},"write_slots":{"0xb":["s2"]},"balance_deltas":{"0xa":"-5"}},{"hash":"0x2","from":"0xa","nonce":1,"accessList":[{"address":"0xb","storageKeys":["s2"]}]}]`))
	f.Fuzz(func(t *testing.T, data []byte) {
		txs, err := IngestEVMMempoolJSON(bytes.NewReader(data))
		if err != nil || len(txs) > 200 {
			return
		}
		for _, mode := range []string{"fast", "deep"} {
			d := NewConflictDAGWithMode(txs, mode)
			if _, err := d.PartitionWaves(); err != nil {
				t.Fatalf("%s: ingested pool did not schedule: %v", mode, err)
			}
			_ = NewMEVDetector(d).DetectThreats()
			_ = d.Report()
		}
		var buf bytes.Buffer
		if err := DumpEVMMempoolJSON(&buf, txs); err != nil {
			t.Fatalf("dump: %v", err)
		}
		if _, err := IngestEVMMempoolJSON(&buf); err != nil {
			t.Fatalf("re-ingest of dumped pool failed: %v\n%s", err, buf.String())
		}
	})
}
