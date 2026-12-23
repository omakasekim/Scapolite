package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type fullDisk struct{}

func (fullDisk) Write([]byte) (int, error) { return 0, errors.New("no space left") }

func TestExitCodes(t *testing.T) {
	pool := filepath.Join(t.TempDir(), "pool.json")
	if err := os.WriteFile(pool, []byte(`[{"hash":"0x1","from":"0xa","to":"0xb"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		args string
		want int
	}{
		{"-h", 0}, {"-f " + pool, 0},
		{"pool.json", 2}, {"-gen -5", 2}, {"-gen 5 -f " + pool, 2},
	} {
		var out, errOut bytes.Buffer
		if got := run(strings.Fields(tt.args), &out, &errOut); got != tt.want {
			t.Errorf("%s: exit %d, want %d (%s)", tt.args, got, tt.want, errOut.String())
		}
	}
	for _, args := range []string{"-demo 3", "-demo 3 -json", "-bench 5 -json"} {
		if got := run(strings.Fields(args), fullDisk{}, &bytes.Buffer{}); got != 1 {
			t.Errorf("%s on a full disk: exit %d, want 1", args, got)
		}
	}
}

func TestReportIsSafeForTheTerminalAndNamesRepeats(t *testing.T) {
	pool := filepath.Join(t.TempDir(), "pool.json")
	tx := `{"hash":"\u001b[2J","from":"0xa","to":"0xb"}`
	if err := os.WriteFile(pool, []byte("["+tx+","+tx+"]"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := run([]string{"-f", pool}, &out, &errOut); code != 0 {
		t.Fatal(errOut.String())
	}
	if strings.ContainsRune(out.String(), 0x1b) || !strings.Contains(out.String(), `\x1b[2j`) {
		t.Errorf("escape sequence not escaped:\n%q", out.String())
	}
	if !strings.Contains(errOut.String(), "1 transactions repeat") {
		t.Errorf("repeated hash not reported: %q", errOut.String())
	}
}
