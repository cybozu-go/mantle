package usecase //nolint:dupl,nolintlint // Run of each role differs as the refactoring goes on.

import (
	"context"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/internal/controller/domain"
	"github.com/cybozu-go/mantle/internal/controller/internal/reconcile"
	aerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
)

// ReconcileMBSecondary reconciles MantleBackup resources on a secondary cluster.
type ReconcileMBSecondary struct {
	reconciler *domain.MBSecondaryReconciler
	k8sClient  KubernetesClient
}

// NewReconcileMBSecondary creates a new ReconcileMBSecondary.
func NewReconcileMBSecondary(k8sClient KubernetesClient, managedCephClusterID string) *ReconcileMBSecondary {
	return &ReconcileMBSecondary{
		reconciler: domain.NewMBSecondaryReconciler(managedCephClusterID, k8sClient),
		k8sClient:  k8sClient,
	}
}

// Run executes the reconciliation logic for a MantleBackup resource.
func (r *ReconcileMBSecondary) Run(
	ctx context.Context,
	backupNamespacedName types.NamespacedName,
) *reconcile.Result {
	backup, err := getResource[mantlev1.MantleBackup](
		ctx, r.k8sClient, backupNamespacedName.Name, backupNamespacedName.Namespace,
	)
	if err != nil {
		if aerrors.IsNotFound(err) {
			return reconcile.Succeeded()
		}

		return reconcile.Failed("failed to get MantleBackup: %w", err)
	}

	var result *reconcile.Result
	if backup.DeletionTimestamp.IsZero() {
		result = r.reconciler.Provision(ctx, backup)
	} else {
		result = r.reconciler.Finalize(ctx, backup)
	}

	err = r.k8sClient.ApplyReconcilerOperations(ctx, r.reconciler.Operations.TakeAll())
	if err != nil {
		return reconcile.Failed("failed to apply reconciler operations: %w", err)
	}

	return result
}
