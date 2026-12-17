package postgres

import "fmt"

// migrationSlot is one entry in the database version sequence.
//
// init.sql is version 1. The first migration produces version 2. Versions
// have to be exactly 2, 3, 4, ... with no gaps and no duplicates.
// TestMigrationSlots fails otherwise. A binary that only compared
// len(migrations) would treat "db_version already equals my target" as
// "my SQL ran" and skip a different migration that occupied the same
// number. append_ready is slot 30. The funding controller is slot 31.
type migrationSlot struct {
	version int64
	name    string
}

// migrationSlots is parallel to migrations. Keep the two in the same order.
var migrationSlots = []migrationSlot{
	{2, "stats_deltas"},
	{3, "stats_deltas_stat_name_idx"},
	{4, "hosts_has_bad_quic_port"},
	{5, "quotas_fund_target_div4"},
	{6, "hosts_quic_and_siamux"},
	{7, "drop_sectors_next_integrity_check_idx"},
	{8, "drop_slabs_digest_idx"},
	{9, "pools"},
	{10, "object_events_object_key_idx"},
	{11, "pool_hosts_sharing_attached"},
	{12, "sector_partial_indexes"},
	{13, "slab_deletion_queue"},
	{14, "slabs_version"},
	{15, "contracts_active_host_size_idx"},
	{16, "preauthorized_keys"},
	{17, "object_slabs_on_delete_restrict"},
	{18, "sharing_keys"},
	{19, "object_events_updated_at_trunc"},
	{20, "hosts_collateral_target_bytes"},
	{21, "accounts_funding_paused"},
	{22, "account_funding_budget"},
	{23, "account_host_deposits"},
	{24, "account_fundable_hosts"},
	{25, "accounts_fundable_set_over_ceiling"},
	{26, "funding_membership"},
	{27, "funding_membership_deltas"},
	{28, "hosts_consecutive_funding_misses"},
	{29, "host_fund_targets"},
	// Slot 30 is append_ready (PR #103). The funding controller is slot 31.
	{30, "append_ready"},
	{31, "funding_controller"},
	{32, "funding_controller_step_pct"},
	{33, "egress_rank"},
	{34, "funding_controller_ratio_band"},
	{35, "ingress_rank"},
	{36, "slab_unrecoverable"},
	{37, "host_block_events"},
	{38, "funding_controller_per_host"},
}

func migrationSlotByName(name string) (migrationSlot, error) {
	for _, slot := range migrationSlots {
		if slot.name == name {
			return slot, nil
		}
	}
	return migrationSlot{}, fmt.Errorf("migration slot %q is not registered", name)
}

// validateMigrationSlots rejects a gap, a duplicate version, a duplicate
// name, or a registry that has drifted from the migration function list.
func validateMigrationSlots() error {
	return checkMigrationSlots(migrationSlots, len(migrations))
}

// checkMigrationSlots is validateMigrationSlots for a caller-supplied list,
// so tests can prove a gap or a duplicate is rejected.
func checkMigrationSlots(slots []migrationSlot, nFuncs int) error {
	if len(slots) != nFuncs {
		return fmt.Errorf("migration slot registry has %d entries, migrations has %d", len(slots), nFuncs)
	}
	seenVersion := make(map[int64]string, len(slots))
	seenName := make(map[string]int64, len(slots))
	for i, slot := range slots {
		want := int64(i + 2)
		if slot.version != want {
			return fmt.Errorf("migration %q has version %d, want %d (skipped or duplicated slot)", slot.name, slot.version, want)
		}
		if prev, ok := seenVersion[slot.version]; ok {
			return fmt.Errorf("duplicate migration version %d (%q and %q)", slot.version, prev, slot.name)
		}
		seenVersion[slot.version] = slot.name
		if slot.name == "" {
			return fmt.Errorf("migration version %d has an empty name", slot.version)
		}
		if prev, ok := seenName[slot.name]; ok {
			return fmt.Errorf("duplicate migration name %q at versions %d and %d", slot.name, prev, slot.version)
		}
		seenName[slot.name] = slot.version
	}
	return nil
}
