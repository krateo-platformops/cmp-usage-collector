package childreader

import (
	"fmt"

	"k8s.io/apimachinery/pkg/api/resource"
)

// ParseCeiling reads the two quantities of the ceiling. Each set one must be above zero; required: both must be set.
func ParseCeiling(cpu, memory string, required bool) (Ceiling, error) {
	var out Ceiling
	for _, v := range []struct {
		name, in string
		set      func(q resource.Quantity)
	}{
		{"cpu", cpu, func(q resource.Quantity) { out.CPU = q.AsApproximateFloat64() }},
		{"memory", memory, func(q resource.Quantity) { out.MemGiB = q.AsApproximateFloat64() / (1 << 30) }},
	} {
		if v.in == "" {
			if required {
				return Ceiling{}, fmt.Errorf("use figures are billed and the ceiling of %s for a container without a limit is not set", v.name)
			}
			continue
		}
		q, err := resource.ParseQuantity(v.in)
		if err != nil || q.Sign() <= 0 {
			return Ceiling{}, fmt.Errorf("ceiling of %s %q: a quantity above zero", v.name, v.in)
		}
		v.set(q)
	}
	return out, nil
}
