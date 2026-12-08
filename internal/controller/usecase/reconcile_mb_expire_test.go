package usecase_test

import (
	"slices"
	"testing"
	"time"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/internal/controller/infra"
	"github.com/cybozu-go/mantle/internal/controller/internal/reconcile"
	"github.com/cybozu-go/mantle/internal/controller/usecase"
	"github.com/stretchr/testify/require"
	aerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

const week = 7 * 24 * time.Hour

func withMBRetainIfExpired() func(*mantlev1.MantleBackup) {
	return func(backup *mantlev1.MantleBackup) {
		backup.Annotations["mantle.cybozu.io/retain-if-expired"] = "true"
	}
}

// setTestMBCreatedAt makes the MantleBackup in envtest look like its RBD snapshot was
// taken at createdAt.
func setTestMBCreatedAt(t *testing.T, backup *mantlev1.MantleBackup, createdAt time.Time) {
	t.Helper()

	backup.Status.CreatedAt = metav1.NewTime(createdAt)
	err := k8sClient.Status().Update(t.Context(), backup)
	require.NoError(t, err)
}

type expireTestCase struct {
	name       string
	backupOpts []func(*mantlev1.MantleBackup)
	createdAt  time.Time
	// expectedResult is the result of Run.
	expectedResult  *reconcile.Result
	expectedDeleted bool
	expectedQueued  bool
}

func expireTestCases() []expireTestCase {
	return []expireTestCase{
		{
			name:            "deletes the expired backup",
			backupOpts:      []func(*mantlev1.MantleBackup){},
			createdAt:       time.Now().Add(-3 * week),
			expectedResult:  reconcile.Succeeded(),
			expectedDeleted: true,
			expectedQueued:  false,
		},
		{
			name:            "schedules the expiration of the backup that has not expired yet",
			backupOpts:      []func(*mantlev1.MantleBackup){},
			createdAt:       time.Now().Add(-1 * week),
			expectedResult:  reconcile.ContinueWithLegacyReconcile(),
			expectedDeleted: false,
			expectedQueued:  true,
		},
		{
			name:            "retains the expired backup with the retain-if-expired annotation",
			backupOpts:      []func(*mantlev1.MantleBackup){withMBRetainIfExpired()},
			createdAt:       time.Now().Add(-3 * week),
			expectedResult:  reconcile.ContinueWithLegacyReconcile(),
			expectedDeleted: false,
			expectedQueued:  false,
		},
	}
}

// testExpire runs the use case that newRunner returns with the infra implementation on
// envtest, and checks that it applies the operations of the expiration issued by the
// domain layer. baseOpts are applied to every MantleBackup so that it passes the
// ownership guard of the role.
func testExpire(
	t *testing.T,
	newRunner func(k8sClient usecase.KubernetesClient) mbRunner,
	baseOpts []func(*mantlev1.MantleBackup),
) {
	t.Helper()

	for _, testCase := range expireTestCases() {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			// Arrange
			namespace := createTestNamespace(t)

			opts := append(slices.Clone(baseOpts), withMBClusterIDLabel(mbManagedCephClusterID))
			backup := newTestMB(namespace, append(opts, testCase.backupOpts...)...)
			createTestMB(t, backup)
			setTestMBCreatedAt(t, backup, testCase.createdAt)

			var queued []types.NamespacedName

			runner := newRunner(infra.NewKubernetesClient(k8sClient, infra.WithExpireQueue(func(evt event.GenericEvent) {
				queued = append(queued, client.ObjectKeyFromObject(evt.Object))
			})))

			// Act
			result := runner.Run(t.Context(), types.NamespacedName{Namespace: namespace, Name: mbName})

			// Assert
			require.Equal(t, testCase.expectedResult, result)

			err := k8sClient.Get(t.Context(), client.ObjectKeyFromObject(backup), &mantlev1.MantleBackup{})
			if testCase.expectedDeleted {
				require.True(t, aerrors.IsNotFound(err), "MantleBackup must be deleted: %v", err)
			} else {
				require.NoError(t, err)
			}

			if testCase.expectedQueued {
				require.Equal(t, []types.NamespacedName{client.ObjectKeyFromObject(backup)}, queued)
			} else {
				require.Empty(t, queued)
			}
		})
	}
}
