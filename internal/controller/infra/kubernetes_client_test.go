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
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	aerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

var (
	errGet    = errors.New("get error")
	errDelete = errors.New("delete error")
)

// createTestNamespace creates a namespace with a unique name in envtest, so that the
// tests running in parallel don't share resources.
func createTestNamespace(t *testing.T) string {
	t.Helper()

	namespace := util.GetUniqueName("ns-")
	err := k8sClient.Create(t.Context(), &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: namespace},
	})
	require.NoError(t, err)

	return namespace
}

// createRBDPVC creates a PVC whose StorageClass is provisioned by RBD of the Ceph
// cluster clusterID. It returns the namespace and the name of the PVC.
func createRBDPVC(t *testing.T, clusterID string) (string, string) {
	t.Helper()

	storageClassName := util.GetUniqueName("sc-")
	err := k8sClient.Create(t.Context(), &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: storageClassName},
		Provisioner: "rook-ceph.rbd.csi.ceph.com",
		Parameters:  map[string]string{"clusterID": clusterID},
	})
	require.NoError(t, err)

	namespace := createTestNamespace(t)
	pvcName := util.GetUniqueName("pvc-")
	err = k8sClient.Create(t.Context(), &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: namespace},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &storageClassName,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	})
	require.NoError(t, err)

	return namespace, pvcName
}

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

func TestKubernetesClient_GetCephClusterIDOfPVC_Found(t *testing.T) {
	t.Parallel()

	// Arrange
	namespace, pvcName := createRBDPVC(t, "ceph-cluster-id")
	kubernetesClient := infra.NewKubernetesClient(k8sClient)

	// Act
	clusterID, found, err := kubernetesClient.GetCephClusterIDOfPVC(t.Context(), namespace, pvcName)

	// Assert
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "ceph-cluster-id", clusterID)
}

func TestKubernetesClient_GetCephClusterIDOfPVC_NotFound(t *testing.T) {
	t.Parallel()

	// Arrange
	namespace := createTestNamespace(t)
	kubernetesClient := infra.NewKubernetesClient(k8sClient)

	// Act
	clusterID, found, err := kubernetesClient.GetCephClusterIDOfPVC(t.Context(), namespace, "pvc-name")

	// Assert
	require.NoError(t, err)
	require.False(t, found)
	require.Empty(t, clusterID)
}

func TestKubernetesClient_GetCephClusterIDOfPVC_GetError(t *testing.T) {
	t.Parallel()

	// Arrange
	kubernetesClient := infra.NewKubernetesClient(interceptor.NewClient(k8sClient, interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errGet
		},
	}))

	// Act
	_, _, err := kubernetesClient.GetCephClusterIDOfPVC(t.Context(), "pvc-namespace", "pvc-name")

	// Assert
	require.ErrorIs(t, err, errGet)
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
