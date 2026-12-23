package cluster

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

var memoryUnits = []struct {
	suffix string
	bytes  int64
}{
	{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"B", 1},
}

// ParseMemory parses a size such as "512MiB", "2GiB" or a number of bytes.
func ParseMemory(s string) (int64, error) {
	number, unit := s, int64(1)
	for _, u := range memoryUnits {
		if n, ok := strings.CutSuffix(s, u.suffix); ok {
			number, unit = n, u.bytes
			break
		}
	}
	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/unit {
		return 0, fmt.Errorf("bad memory size %q, want for example 512MiB", s)
	}
	return n * unit, nil
}

// FormatMemory is the inverse of ParseMemory. It rounds down to three or more
// significant digits.
func FormatMemory(bytes int64) string {
	for _, u := range memoryUnits {
		if bytes%u.bytes == 0 && bytes != 0 || bytes >= 1000*u.bytes {
			return fmt.Sprintf("%d%s", bytes/u.bytes, u.suffix)
		}
	}
	return "0B"
}

// ParseCPU parses a number of cores such as "0.5" into thousandths.
func ParseCPU(s string) (int64, error) {
	cores, err := strconv.ParseFloat(s, 64)
	milli := math.Round(cores * 1000)
	if err != nil || !(milli >= 1 && milli <= 1e9) {
		return 0, fmt.Errorf("bad cpu %q, want a number of cores of at least 0.001", s)
	}
	return int64(milli), nil
}

// FormatCPU is the inverse of ParseCPU.
func FormatCPU(milli int64) string { return strconv.FormatFloat(float64(milli)/1000, 'f', -1, 64) }
