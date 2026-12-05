package venuemap

import (
	"crypto/sha256"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestConfiguredUniverse(t *testing.T) {
	m, err := Load("../../config/venue-map.toml")
	if err != nil {
		t.Fatal(err)
	}
	if len(m.BinanceSymbols) != 217 {
		t.Fatalf("Binance symbols: %d", len(m.BinanceSymbols))
	}
	if got := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(m.BinanceSymbols, "\n")+"\n"))); got != "b969b8d386548d164ce19366daef316e76870211f22e42fa09da941fc5dc6150" {
		t.Fatalf("allowlist differs from owner selection: %s", got)
	}
	allowed := map[string]bool{}
	for _, s := range m.BinanceSymbols {
		if !strings.HasSuffix(s, "USDT") || allowed[s] {
			t.Fatalf("invalid symbol %q", s)
		}
		allowed[s] = true
	}
	if allowed["BTCUSDT"] || !allowed["龙虾USDT"] {
		t.Fatal("incorrect scope")
	}
	for venue, count := range map[string]int{"bybit": 195, "okx": 129, "bitget": 185, "gate": 211, "mexc": 211, "kucoin": 204} {
		var want []string
		for _, p := range m.Pairs {
			if p.Venue == venue && (p.Status == "auto" || p.Status == "reviewed") {
				if !allowed[p.Binance] {
					t.Fatalf("%s outside scope: %s", venue, p.Binance)
				}
				want = append(want, p.Symbol)
			}
		}
		sort.Strings(want)
		if got := m.Symbols(venue); len(got) != count || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, want %v", venue, got, want)
		}
		if _, ok := m.Binance(venue, "UNKNOWN"); ok {
			t.Fatalf("unknown symbol accepted")
		}
	}
	b, err := os.ReadFile("../../config/venue-map.toml")
	if err != nil {
		t.Fatal(err)
	}
	f := t.TempDir() + "/map.toml"
	b = append(b, []byte("\n[[pair]]\nbinance='BTCUSDT'\nvenue='gate'\nsymbol='BTC_USDT'\nstatus='auto'\n")...)
	if err := os.WriteFile(f, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(f); err == nil {
		t.Fatal("removed symbol accepted")
	}
}
