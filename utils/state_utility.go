package utils

import "github.com/datazip-inc/olake/constants"

// binarySupportStateVersion is the first state version that keeps binary values as bytes rather than text.
// Older state keeps them as text so an existing destination column does not change type on upgrade.
const binarySupportStateVersion = 8

// IsBinarySupported reports whether the loaded state (version 8 on) keeps binary values as bytes rather than text
func IsBinarySupported() bool {
	return constants.LoadedStateVersion >= binarySupportStateVersion
}

// decimalSupportStateVersion is the first state version that maps exact decimal columns to decimal(p,s).
// Older state keeps them as double so an existing destination column does not change type on upgrade.
const decimalSupportStateVersion = 9

// IsDecimalSupported reports whether the loaded state (version 9 on) maps exact decimal columns to decimal(p,s) rather than double
func IsDecimalSupported() bool {
	return constants.LoadedStateVersion >= decimalSupportStateVersion
}

// fixedTimeSupportStateVersion is the first state version that reads MySQL TIMESTAMP as its UTC instant, keeps
// DATE and DATETIME zoneless, and counts day and hour partitions as Iceberg does for every driver.
const fixedTimeSupportStateVersion = 10

// IsFixedTimeSupported reports whether the loaded state (version 10 on) reads MySQL TIMESTAMP in UTC, maps
// DATE and DATETIME to date and timestamp without zone, and, for every driver, counts the arrow writer's day and
// hour partitions of a timestamptz as Iceberg does.
func IsFixedTimeSupported() bool {
	return constants.LoadedStateVersion >= fixedTimeSupportStateVersion
}

// scopedCDCColumnsStateVersion is the first state version that writes the CDC metadata columns (_cdc_timestamp
// and each driver's source-log coordinates) only for cdc and strict_cdc streams. Older state keeps writing them
// for every sync mode so an existing destination does not lose columns on upgrade.
const scopedCDCColumnsStateVersion = 11

// IsCDCColumnsScoped reports whether the loaded state (version 11 on) writes the CDC metadata columns only for
// cdc and strict_cdc streams rather than for every sync mode
func IsCDCColumnsScoped() bool {
	return constants.LoadedStateVersion >= scopedCDCColumnsStateVersion
}
