package domain

import (
	"context"
	"time"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/internal/controller/internal/reconcile"
	"k8s.io/kube-openapi/pkg/validation/strfmt"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// MBKubernetesClient is the Kubernetes client that the domain reconcilers of MantleBackup use.
type MBKubernetesClient interface { //nolint:iface // It gets more methods as more reconciliation moves here.
	PVCClusterIDGetter
}

// isCreatedWhenMantleControllerWasSecondary returns true iff the MantleBackup
// is created by the secondary mantle.
func isCreatedWhenMantleControllerWasSecondary(backup *mantlev1.MantleBackup) bool {
	_, ok := backup.Annotations[AnnotRemoteUID]

	return ok
}

// skipBackupCreatedAsSecondary stops the reconciliation of a MantleBackup on a standalone or
// primary cluster that was created by a remote mantle-controller.
func skipBackupCreatedAsSecondary(ctx context.Context) *reconcile.Result {
	log.FromContext(ctx).Info(
		"skipping to reconcile the MantleBackup created by a remote mantle-controller to prevent accidental data loss",
	)

	return reconcile.Succeeded()
}

// DeleteMantleBackupOperation represents an operation to delete a MantleBackup.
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

// expire deletes the backup if expired, or schedules its reconciliation at the expiration
// if not yet. After scheduling, it returns nil to continue the reconciliation, because
// scheduling doesn't affect the later processes.
func expire(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	operations *ReconcilerOperations,
) *reconcile.Result {
	if backup.Status.CreatedAt.IsZero() {
		// the RBD snapshot has not be taken yet, do nothing.
		return nil
	}

	if !backup.DeletionTimestamp.IsZero() {
		// DeletionTimestamp is already set; let the caller handle finalization.
		return nil
	}

	if v, ok := backup.Annotations[AnnotRetainIfExpired]; ok && v == annotRetainIfExpiredValue {
		// retain this backup.
		// If the annotation is deleted, reconciliation will run, so no need to schedule.
		return nil
	}

	expire, err := strfmt.ParseDuration(backup.Spec.Expire)
	if err != nil {
		return reconcile.Failed("failed to parse expire duration: %w", err)
	}

	expireAt := backup.Status.CreatedAt.Add(expire)
	if time.Now().UTC().After(expireAt) {
		log.FromContext(ctx).Info("delete expired backup", "createdAt", backup.Status.CreatedAt, "expire", expire)
		operations.Append(&DeleteMantleBackupOperation{Backup: backup})

		return reconcile.Succeeded()
	}

	// The operation may be issued many times, but it is safe because workqueue AddAfter
	// deduplicates events for same object.
	operations.Append(&ScheduleExpireOperation{Backup: backup})

	return nil
}
