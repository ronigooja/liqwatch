package venue

import (
	"log"

	"github.com/ronigooja/liqwatch/internal/venuemap"
)

// Filter keeps symbols with usable mappings, preserving venue symbol names and order.
func Filter(syms []Symbol, m *venuemap.Map, venueName string) []Symbol {
	allowed := map[string]bool{}
	for _, s := range m.Symbols(venueName) {
		allowed[s] = true
	}
	var out []Symbol
	for _, s := range syms {
		if allowed[s] {
			out = append(out, s)
		}
	}
	log.Printf("venue=%s mapping_dropped=%d", venueName, len(syms)-len(out))
	return out
}
