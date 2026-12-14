package contracts

import (
	"encoding/json"
	"os"
	"time"
)

// OfferNFromFileMaxAge returns a provider for the live bag size (El Grande's
// offer_n), read from the debug snapshot file hostfilter's l3geo package
// writes (currently /var/lib/tessera/l3-offer.json, refreshed roughly every
// 30s). That file's own `note` field says "debug snapshot only -- not
// consulted for serve"; it is fine for this purpose, which only needs an
// occasionally-stale bag-size hint, not a serve-path decision.
//
// A missing file, malformed document, non-positive offer_n, or a
// missing/unparsable/stale computed_at timestamp (older than maxAge, or
// implausibly in the future) all make the provider return 0, which
// currentOfferN turns into defaultOfferN (40) -- per the "prefund $0.01/bag"
// packet's own "if offer_n is unavailable, fall back to 40". Unlike the
// SC/USD rate (siacoin_from_usd fails closed on no rate), there is no
// fail-closed mode for offer_n: a missing/stale bag-size hint just uses the
// documented default bag size instead of blocking funding.
func OfferNFromFileMaxAge(path string, maxAge time.Duration) func() int {
	// maxFutureSkew bounds how far computed_at may lead the local clock. A
	// timestamp further in the future is treated as invalid rather than
	// fresh, so a corrupt writer cannot pin a value as fresh indefinitely.
	const maxFutureSkew = 5 * time.Minute
	return func() int {
		buf, err := os.ReadFile(path)
		if err != nil {
			return 0
		}
		var doc struct {
			OfferN     int    `json:"offer_n"`     //nolint:tagliatelle // external seeder file schema, don't rename
			ComputedAt string `json:"computed_at"` //nolint:tagliatelle // external seeder file schema, don't rename
		}
		if err := json.Unmarshal(buf, &doc); err != nil {
			return 0
		} else if doc.OfferN <= 0 {
			return 0
		}

		computedAt, err := time.Parse(time.RFC3339, doc.ComputedAt)
		if err != nil {
			return 0
		} else if now := time.Now(); computedAt.After(now.Add(maxFutureSkew)) {
			return 0
		} else if now.Sub(computedAt) > maxAge {
			return 0
		}
		return doc.OfferN
	}
}
