package postgres

import (
	"context"
	"errors"

	"go.sia.tech/core/types"
	"go.sia.tech/indexd/contracts"
	"go.sia.tech/indexd/hosts"
	"go.sia.tech/indexd/pins"
)

// PinnedSettings returns the pinned settings.
func (s *Store) PinnedSettings() (ps pins.PinnedSettings, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		query := `SELECT pins_currency, pins_min_collateral, pins_max_storage_price, pins_max_ingress_price, pins_max_egress_price FROM global_settings`
		return tx.QueryRow(ctx, query).Scan(
			&ps.Currency,
			&ps.MinCollateral,
			&ps.MaxStoragePrice,
			&ps.MaxIngressPrice,
			&ps.MaxEgressPrice,
		)
	})
	return
}

// UpdatePinnedSettings updates the pinned settings.
func (s *Store) UpdatePinnedSettings(ps pins.PinnedSettings) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		query := `UPDATE global_settings SET pins_currency = $1, pins_min_collateral = $2, pins_max_storage_price = $3, pins_max_ingress_price = $4, pins_max_egress_price = $5`
		_, err := tx.Exec(ctx, query, ps.Currency, ps.MinCollateral, ps.MaxStoragePrice, ps.MaxIngressPrice, ps.MaxEgressPrice)
		return err
	})
}

// UpdateMaintenanceSettings updates the maintenance settings.
func (s *Store) UpdateMaintenanceSettings(settings contracts.MaintenanceSettings) error {
	return s.transaction(func(ctx context.Context, tx *txn) error { return setMaintenanceSettings(ctx, tx, settings) })
}

// UsabilitySettings returns the usability settings used in the host's usability checks.
func (s *Store) UsabilitySettings() (us hosts.UsabilitySettings, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		// TESSERA FORK: hosts_collateral_target_bytes added -- see CONTEXT-INDEXD-FORKS.md
		query := `SELECT hosts_max_egress_price, hosts_max_ingress_price, hosts_max_storage_price, hosts_min_collateral, hosts_min_protocol_version, hosts_collateral_target_bytes FROM global_settings`
		var collateralTarget uint64
		if err := tx.QueryRow(ctx, query).Scan(
			(*sqlCurrency)(&us.MaxEgressPrice),
			(*sqlCurrency)(&us.MaxIngressPrice),
			(*sqlCurrency)(&us.MaxStoragePrice),
			(*sqlCurrency)(&us.MinCollateral),
			(*sqlProtocolVersion)(&us.MinProtocolVersion),
			&collateralTarget,
		); err != nil {
			return err
		}
		us.CollateralTargetBytes = &collateralTarget
		return nil
	})
	return
}

// UpdateUsabilitySettings updates the usability settings.
func (s *Store) UpdateUsabilitySettings(us hosts.UsabilitySettings) error {
	return s.transaction(func(ctx context.Context, tx *txn) error { return setUsabilitySettings(ctx, tx, us) })
}

// LastScannedIndex returns the last scanned index.
func (s *Store) LastScannedIndex() (ci types.ChainIndex, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		return tx.QueryRow(ctx, `SELECT scanned_height, scanned_block_id FROM global_settings`).Scan(&ci.Height, (*sqlHash256)(&ci.ID))
	})
	return
}

// SetCheckpoint sets the consensus checkpoint index for the store.
func (s *Store) SetCheckpoint(index types.ChainIndex) error {
	return s.transaction(func(ctx context.Context, tx *txn) error {
		_, err := tx.Exec(ctx, `UPDATE global_settings SET scanned_height = $1, scanned_block_id = $2`, index.Height, sqlHash256(index.ID))
		return err
	})
}

// UpdateLastScannedIndex updates the last scanned index.
func (u *updateTx) UpdateLastScannedIndex(ci types.ChainIndex) error {
	_, err := u.tx.Exec(u.ctx, `UPDATE global_settings SET scanned_height = $1, scanned_block_id = $2`, ci.Height, sqlHash256(ci.ID))
	return err
}

func setMaintenanceSettings(ctx context.Context, tx *txn, settings contracts.MaintenanceSettings) error {
	_, err := tx.Exec(ctx, `UPDATE global_settings SET contracts_maintenance_enabled = $1, contracts_wanted = $2, contracts_renew_window = $3, contracts_period = $4`,
		settings.Enabled, settings.WantedContracts, settings.RenewWindow, settings.Period)
	return err
}

func setUsabilitySettings(ctx context.Context, tx *txn, settings hosts.UsabilitySettings) error {
	query := `UPDATE global_settings SET hosts_max_egress_price = $1, hosts_max_ingress_price = $2, hosts_max_storage_price = $3, hosts_min_collateral = $4, hosts_min_protocol_version = $5`
	_, err := tx.Exec(ctx, query, sqlCurrency(settings.MaxEgressPrice), sqlCurrency(settings.MaxIngressPrice), sqlCurrency(settings.MaxStoragePrice), sqlCurrency(settings.MinCollateral), sqlProtocolVersion(settings.MinProtocolVersion))
	if err != nil {
		return err
	}
	// TESSERA FORK -- see CONTEXT-INDEXD-FORKS.md.
	// Updated separately and ONLY when supplied. A PUT that omits the field must
	// leave the stored value untouched rather than reset it: this gate decides
	// which hosts are usable at all, so silently zeroing it on an unrelated
	// price update would either blocklist everything or admit everything.
	// The CHECK constraint (> 0) rejects a zero anyway; guard here for a clear
	// error instead of a constraint violation.
	if settings.CollateralTargetBytes != nil {
		if *settings.CollateralTargetBytes == 0 {
			return errors.New("collateralTargetBytes must be greater than zero")
		}
		if _, err := tx.Exec(ctx, `UPDATE global_settings SET hosts_collateral_target_bytes = $1`, *settings.CollateralTargetBytes); err != nil {
			return err
		}
	}
	return nil
}

// FundingControllerState returns the live funding controller state.
// See contracts.FundingControllerState. cmd/fundingcontrol is the only
// writer; this method does not update the row.
func (s *Store) FundingControllerState() (fcs contracts.FundingControllerState, err error) {
	err = s.transaction(func(ctx context.Context, tx *txn) error {
		const query = `SELECT funding_controller_target_usd::float8, funding_controller_fallback_usd::float8,
			funding_controller_upper_bound, funding_controller_lower_bound, funding_controller_step_usd::float8,
			funding_controller_step_pct::float8,
			funding_controller_upper_bound_ratio::float8, funding_controller_lower_bound_ratio::float8,
			funding_controller_stale_hours, funding_controller_last_measurement_peak_refusals,
			funding_controller_last_measurement_at, funding_controller_armed,
			funding_controller_min_target_usd::float8, funding_controller_max_target_usd::float8,
			funding_controller_max_step_usd::float8, funding_controller_cooldown_hours,
			funding_controller_last_applied_at
			FROM global_settings`
		return tx.QueryRow(ctx, query).Scan(
			&fcs.TargetUSD, &fcs.FallbackUSD, &fcs.UpperBound, &fcs.LowerBound, &fcs.StepUSD,
			&fcs.StepPct,
			&fcs.UpperBoundRatio, &fcs.LowerBoundRatio,
			&fcs.StaleHours, &fcs.LastMeasurementPeakRefusals, &fcs.LastMeasurementAt,
			&fcs.Armed, &fcs.MinTargetUSD, &fcs.MaxTargetUSD, &fcs.MaxStepUSD,
			&fcs.CooldownHours, &fcs.LastAppliedAt,
		)
	})
	return
}
