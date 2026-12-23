package cluster

import "testing"

func TestUnits(t *testing.T) {
	for in, want := range map[string]int64{"1": 1, "10B": 10, "3KiB": 3 << 10, "512MiB": 512 << 20, "2GiB": 2 << 30} {
		if got, err := ParseMemory(in); err != nil || got != want {
			t.Errorf("ParseMemory(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "0", "-1", "MiB", "1.5GiB", "9223372036854775807GiB", "5MB"} {
		if got, err := ParseMemory(in); err == nil {
			t.Errorf("ParseMemory(%q) = %d, want an error", in, got)
		}
	}
	for in, want := range map[int64]string{0: "0B", 100: "100B", 64 << 20: "64MiB", 16_000_000_000: "15258MiB", 1500: "1500B"} {
		if got := FormatMemory(in); got != want {
			t.Errorf("FormatMemory(%d) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]int64{"1": 1000, "0.5": 500, "2.25": 2250, "0.001": 1} {
		if got, err := ParseCPU(in); err != nil || got != want || FormatCPU(got) != in {
			t.Errorf("ParseCPU(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "0", "-1", "x", "NaN", "Inf", "1e99"} {
		if got, err := ParseCPU(in); err == nil {
			t.Errorf("ParseCPU(%q) = %d, want an error", in, got)
		}
	}
}
