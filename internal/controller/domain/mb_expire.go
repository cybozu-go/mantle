package domain

import (
	mantlev1 "github.com/cybozu-go/mantle/api/v1"
)

// DeleteMantleBackupOperation represents an operation to delete an expired MantleBackup.
type DeleteMantleBackupOperation struct {
	Backup *mantlev1.MantleBackup
}

func (*DeleteMantleBackupOperation) isOperation() {}

// ScheduleExpireOperation represents an operation to reconcile a MantleBackup again
// when it expires.
type ScheduleExpireOperation struct {
	Backup *mantlev1.MantleBackup
}

func (*ScheduleExpireOperation) isOperation() {}
