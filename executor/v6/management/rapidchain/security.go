package rapidchain

import (
	"fmt"
	"math/big"
)

// HypergeometricTail is inclusive at cutoff. Callers must choose the integer convention.
func HypergeometricTail(population, risky, sample, cutoff int) (*big.Rat, error) {
	if population < 1 || risky < 0 || risky > population || sample < 1 || sample > population || cutoff < 0 {
		return nil, fmt.Errorf("invalid hypergeometric parameters")
	}
	sum := new(big.Int)
	for count := max(cutoff, sample-(population-risky)); count <= min(sample, risky); count++ {
		riskyWays := new(big.Int).Binomial(int64(risky), int64(count))
		cleanWays := new(big.Int).Binomial(int64(population-risky), int64(sample-count))
		sum.Add(sum, riskyWays.Mul(riskyWays, cleanWays))
	}
	return new(big.Rat).SetFrac(sum, new(big.Int).Binomial(int64(population), int64(sample))), nil
}

func riskThresholds(size int) (native, common int) {
	return (size + 1) / 2, (size-1)/3 + 1
}
