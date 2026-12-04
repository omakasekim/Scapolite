package dag

import (
	"strings"
	"testing"
)

// Ethereum JSON-RPC (eth_getTransactionByHash, txpool_content) encodes nonce and gas as
// 0x-prefixed hex quantities and calldata under "input"; ingestion must accept that shape.
func TestIngestEVMMempoolJSONAcceptsRPCHexQuantities(t *testing.T) {
	rpcJSON := `[{
		"hash": "0xaa",
		"from": "0x1111111111111111111111111111111111111111",
		"to": "0x2222222222222222222222222222222222222222",
		"nonce": "0x1f",
		"gas": "0x5208",
		"gasPrice": "0x3b9aca00",
		"value": "0x0",
		"input": "0xd0e30db0"
	}]`
	txs, err := IngestEVMMempoolJSON(strings.NewReader(rpcJSON))
	if err != nil {
		t.Fatalf("IngestEVMMempoolJSON rejected RPC-format transaction: %v", err)
	}
	if len(txs) != 1 {
		t.Fatalf("expected 1 transaction, got %d", len(txs))
	}
	tx := txs[0]
	if tx.Nonce != 31 {
		t.Errorf("nonce: got %d, want 31", tx.Nonce)
	}
	if tx.GasLimit != 21000 {
		t.Errorf("gas limit: got %d, want 21000", tx.GasLimit)
	}
	if tx.Action != "weth_wrap" {
		t.Errorf("calldata from \"input\" not decoded: action %q, want weth_wrap", tx.Action)
	}
}

func TestIngestEVMMempoolJSONDecimalQuantitiesStillAccepted(t *testing.T) {
	txs, err := IngestEVMMempoolJSON(strings.NewReader(`[{"hash":"0xab","from":"0x1","to":"0x2","nonce":7,"gas_limit":"50000"}]`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if txs[0].Nonce != 7 || txs[0].GasLimit != 50000 {
		t.Fatalf("got nonce=%d gasLimit=%d, want 7 and 50000", txs[0].Nonce, txs[0].GasLimit)
	}
}

func TestIngestEVMMempoolJSONRejectsInvalidQuantities(t *testing.T) {
	cases := map[string]string{
		"nonce overflows uint64": `[{"from":"0x1","to":"0x2","nonce":"0x10000000000000000"}]`,
		"negative nonce":         `[{"from":"0x1","to":"0x2","nonce":-1}]`,
		"fractional gas":         `[{"from":"0x1","to":"0x2","nonce":1,"gas":1.5}]`,
		"garbage nonce":          `[{"from":"0x1","to":"0x2","nonce":"0xzz"}]`,
		"negative value":         `[{"from":"0x1","to":"0x2","nonce":1,"value":"-100"}]`,
		"negative gasPrice":      `[{"from":"0x1","to":"0x2","nonce":1,"gasPrice":"-5"}]`,
		"negative priority fee":  `[{"from":"0x1","to":"0x2","nonce":1,"maxPriorityFeePerGas":"-0x1"}]`,
	}
	for name, input := range cases {
		if _, err := IngestEVMMempoolJSON(strings.NewReader(input)); err == nil {
			t.Errorf("%s: expected an error, got none", name)
		}
	}
}

// Negative balance deltas are legitimate debits and must keep parsing.
func TestIngestEVMMempoolJSONAllowsNegativeBalanceDelta(t *testing.T) {
	txs, err := IngestEVMMempoolJSON(strings.NewReader(`[{"from":"0x1","to":"0x2","nonce":1,"balance_deltas":{"0x1":"-100"}}]`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := txs[0].BalanceReads["0x1"]; !ok {
		t.Fatalf("negative balance delta should mark a balance read on 0x1")
	}
}
