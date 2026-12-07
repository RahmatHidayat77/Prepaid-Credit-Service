package money

import "testing"

func TestParse(t *testing.T) {
	ok := map[string]string{
		"100": "100.00", "100.0": "100.00", "100.00": "100.00", "0.01": "0.01",
		"0.5": "0.50", "007.10": "7.10", "999999999999.99": "999999999999.99",
	}
	for in, want := range ok {
		got, err := Parse(in)
		if err != nil || got != want {
			t.Errorf("Parse(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	bad := []string{"", "0", "0.00", "-1", "+1", "1.234", "1.", ".5", "abc", "1e3", " 1", "1 ", "1,5",
		"1000000000000.00", "NaN", "Infinity", "0x10", "١٢٣"}
	for _, in := range bad {
		if got, err := Parse(in); err == nil {
			t.Errorf("Parse(%q) = %q; want error", in, got)
		}
	}
}
