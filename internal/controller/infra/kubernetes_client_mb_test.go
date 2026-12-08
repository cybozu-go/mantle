package infra_test

import (
	"context"
	"errors"
	"testing"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/internal/controller/domain"
	"github.com/cybozu-go/mantle/internal/controller/infra"
	"github.com/cybozu-go/mantle/test/util"
	"github.com/stretchr/testify/require"
	aerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

var errDelete = errors.New("delete error")

func newTestMB(namespace string) *mantlev1.MantleBackup {
	return &mantlev1.MantleBackup{
		ObjectMeta: metav1.ObjectMeta{Name: util.GetUniqueName("mb-"), Namespace: namespace},
		Spec:       mantlev1.MantleBackupSpec{PVC: "pvc-name", Expire: "2w"},
	}
}

// expireQueue records the events that ScheduleExpireOperation enqueues.
type expireQueue struct {
	events []event.GenericEvent
}

func (q *expireQueue) enqueue(evt event.GenericEvent) {
	q.events = append(q.events, evt)
}

func TestKubernetesClient_ApplyReconcilerOperations_DeleteMantleBackup(t *testing.T) {
	t.Parallel()

	// Arrange
	backup := newTestMB(createTestNamespace(t))
	err := k8sClient.Create(t.Context(), backup)
	require.NoError(t, err)

	kubernetesClient := infra.NewKubernetesClient(k8sClient)

	// Act
	err = kubernetesClient.ApplyReconcilerOperations(t.Context(), []domain.Operation{
		&domain.DeleteMantleBackupOperation{Backup: backup},
	})

	// Assert
	require.NoError(t, err)

	err = k8sClient.Get(t.Context(), client.ObjectKeyFromObject(backup), &mantlev1.MantleBackup{})
	require.True(t, aerrors.IsNotFound(err), "MantleBackup must be deleted: %v", err)
}

func TestKubernetesClient_ApplyReconcilerOperations_DeleteMantleBackup_NotFound(t *testing.T) {
	t.Parallel()

	// Arrange
	backup := newTestMB(createTestNamespace(t))
	kubernetesClient := infra.NewKubernetesClient(k8sClient)

	// Act
	err := kubernetesClient.ApplyReconcilerOperations(t.Context(), []domain.Operation{
		&domain.DeleteMantleBackupOperation{Backup: backup},
	})

	// Assert
	require.NoError(t, err)
}

func TestKubernetesClient_ApplyReconcilerOperations_DeleteMantleBackup_Recreated(t *testing.T) {
	t.Parallel()

	// Arrange
	oldBackup := newTestMB(createTestNamespace(t))
	err := k8sClient.Create(t.Context(), oldBackup)
	require.NoError(t, err)
	err = k8sClient.Delete(t.Context(), oldBackup)
	require.NoError(t, err)

	recreatedBackup := &mantlev1.MantleBackup{
		ObjectMeta: metav1.ObjectMeta{Name: oldBackup.Name, Namespace: oldBackup.Namespace},
		Spec:       oldBackup.Spec,
	}
	err = k8sClient.Create(t.Context(), recreatedBackup)
	require.NoError(t, err)

	kubernetesClient := infra.NewKubernetesClient(k8sClient)

	// Act
	err = kubernetesClient.ApplyReconcilerOperations(t.Context(), []domain.Operation{
		&domain.DeleteMantleBackupOperation{Backup: oldBackup},
	})

	// Assert
	require.Error(t, err)

	err = k8sClient.Get(t.Context(), client.ObjectKeyFromObject(recreatedBackup), &mantlev1.MantleBackup{})
	require.NoError(t, err, "the recreated MantleBackup must not be deleted")
}

func TestKubernetesClient_ApplyReconcilerOperations_ScheduleExpire(t *testing.T) {
	t.Parallel()

	// Arrange
	backup := newTestMB("mb-namespace")
	queue := &expireQueue{events: nil}
	kubernetesClient := infra.NewKubernetesClient(k8sClient, infra.WithExpireQueue(queue.enqueue))

	// Act
	err := kubernetesClient.ApplyReconcilerOperations(t.Context(), []domain.Operation{
		&domain.ScheduleExpireOperation{Backup: backup},
	})

	// Assert
	require.NoError(t, err)
	require.Equal(t, []event.GenericEvent{{Object: backup}}, queue.events)
}

func TestKubernetesClient_ApplyReconcilerOperations_ScheduleExpire_WithoutExpireQueue(t *testing.T) {
	t.Parallel()

	// Arrange
	backup := newTestMB("mb-namespace")
	kubernetesClient := infra.NewKubernetesClient(k8sClient)

	// Act
	err := kubernetesClient.ApplyReconcilerOperations(t.Context(), []domain.Operation{
		&domain.ScheduleExpireOperation{Backup: backup},
	})

	// Assert
	require.Error(t, err)
}

func TestKubernetesClient_ApplyReconcilerOperations_RunsAllOperationsInOrder(t *testing.T) {
	t.Parallel()

	// Arrange
	deletedBackup := newTestMB("mb-namespace")
	scheduledBackup1 := newTestMB("mb-namespace")
	scheduledBackup2 := newTestMB("mb-namespace")
	queue := &expireQueue{events: nil}
	kubernetesClient := infra.NewKubernetesClient(
		interceptor.NewClient(k8sClient, interceptor.Funcs{
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
				return errDelete
			},
		}),
		infra.WithExpireQueue(queue.enqueue),
	)

	// Act
	err := kubernetesClient.ApplyReconcilerOperations(t.Context(), []domain.Operation{
		&domain.ScheduleExpireOperation{Backup: scheduledBackup1},
		&domain.DeleteMantleBackupOperation{Backup: deletedBackup},
		&domain.ScheduleExpireOperation{Backup: scheduledBackup2},
	})

	// Assert
	require.ErrorIs(t, err, errDelete)
	require.Equal(t, []event.GenericEvent{{Object: scheduledBackup1}, {Object: scheduledBackup2}}, queue.events)
}
