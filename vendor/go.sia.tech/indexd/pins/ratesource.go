package pins

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrSharedRateUnavailable is returned for USD when the shared SC/USD rate
// is missing, malformed or older than its maximum age.
var ErrSharedRateUnavailable = errors.New("shared SC/USD rate unavailable or stale")

// sharedRateExplorer answers USD from the shared SC/USD rate and delegates
// every other currency to an explorer.
type sharedRateExplorer struct {
	usd   func() (float64, bool)
	other Explorer
}

// NewSharedRateExplorer returns an Explorer whose USD rate is usd, the same
// SC/USD provider the funding, repair-cost and hostfilter paths read
// (repaircost.RateFromFileMaxAge over TESSERA_SC_USD_FILE). Price pins then
// convert their USD policy at exactly the rate funding uses, instead of a
// second, independently timed fetch from the explorer that drifted from it
// (0.00050677 vs 0.00051675 on 2026-12-09). Other currencies go to other,
// which may be nil.
//
// When usd reports no usable rate, SiacoinExchangeRate returns
// ErrSharedRateUnavailable and updatePrices leaves the stored SC caps
// unchanged: the pins fail open at their last good value.
func NewSharedRateExplorer(usd func() (float64, bool), other Explorer) Explorer {
	return sharedRateExplorer{usd: usd, other: other}
}

// SiacoinExchangeRate implements Explorer.
func (s sharedRateExplorer) SiacoinExchangeRate(ctx context.Context, currency string) (float64, error) {
	if strings.EqualFold(currency, "usd") {
		if s.usd != nil {
			if rate, ok := s.usd(); ok && rate > 0 {
				return rate, nil
			}
		}
		return 0, ErrSharedRateUnavailable
	}
	if s.other == nil {
		return 0, fmt.Errorf("no exchange rate source for currency %q", currency)
	}
	return s.other.SiacoinExchangeRate(ctx, currency)
}
