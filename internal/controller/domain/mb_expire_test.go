package domain_test

import (
	"slices"
	"testing"
	"time"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/internal/controller/domain"
	"github.com/cybozu-go/mantle/internal/controller/internal/reconcile"
	"github.com/stretchr/testify/require"
)

const week = 7 * 24 * time.Hour

// annotRetainIfExpired is written as a literal instead of referring to the constant of
// the domain package, because users set the annotation by hand.
const annotRetainIfExpired = "mantle.cybozu.io/retain-if-expired"

type expireTestCase struct {
	name string
	opts []optionMB
	// withoutBaseOpts is true if opts are used without baseOpts, so that the
	// MantleBackup fails the ownership guard.
	withoutBaseOpts bool
	// expected is the result of the reconciliation. A nil expected means that the
	// MantleBackup is left to the legacy reconciliation.
	expected       *reconcile.Result
	expectedFailed bool
	// expectedOperations returns the operations that the reconciler must issue for
	// the MantleBackup.
	expectedOperations func(backup *mantlev1.MantleBackup) []domain.Operation
}

func noOperations(*mantlev1.MantleBackup) []domain.Operation {
	return []domain.Operation{}
}

func deleteOperation(backup *mantlev1.MantleBackup) []domain.Operation {
	return []domain.Operation{&domain.DeleteMantleBackupOperation{Backup: backup}}
}

func scheduleExpireOperation(backup *mantlev1.MantleBackup) []domain.Operation {
	return []domain.Operation{&domain.ScheduleExpireOperation{Backup: backup}}
}

// The default expire of the MantleBackups is 2w.
func mbExpired() optionMB    { return mbWithCreatedAt(time.Now().Add(-3 * week)) }
func mbNotExpired() optionMB { return mbWithCreatedAt(time.Now().Add(-1 * week)) }

// expireTestCases returns the test cases of the expiration for the MantleBackups that
// the reconciler may touch.
func expireTestCases() []expireTestCase {
	return []expireTestCase{
		{
			name:               "deletes the expired backup",
			opts:               []optionMB{mbExpired()},
			withoutBaseOpts:    false,
			expected:           reconcile.Succeeded(),
			expectedFailed:     false,
			expectedOperations: deleteOperation,
		},
		{
			name:               "schedules the expiration of the backup that has not expired yet",
			opts:               []optionMB{mbNotExpired()},
			withoutBaseOpts:    false,
			expected:           nil,
			expectedFailed:     false,
			expectedOperations: scheduleExpireOperation,
		},
		{
			name:               "retains the expired backup with the retain-if-expired annotation",
			opts:               []optionMB{mbExpired(), mbWithAnnotation(annotRetainIfExpired, "true")},
			withoutBaseOpts:    false,
			expected:           nil,
			expectedFailed:     false,
			expectedOperations: noOperations,
		},
		{
			name:               "deletes the expired backup whose retain-if-expired annotation is not true",
			opts:               []optionMB{mbExpired(), mbWithAnnotation(annotRetainIfExpired, "false")},
			withoutBaseOpts:    false,
			expected:           reconcile.Succeeded(),
			expectedFailed:     false,
			expectedOperations: deleteOperation,
		},
		{
			name:               "does nothing before the snapshot is taken",
			opts:               []optionMB{},
			withoutBaseOpts:    false,
			expected:           nil,
			expectedFailed:     false,
			expectedOperations: noOperations,
		},
		{
			name:               "fails if the expire cannot be parsed",
			opts:               []optionMB{mbExpired(), mbWithExpire("invalid")},
			withoutBaseOpts:    false,
			expected:           nil,
			expectedFailed:     true,
			expectedOperations: noOperations,
		},
		{
			name:               "does not delete the expired backup being deleted",
			opts:               []optionMB{mbExpired(), mbBeingDeleted()},
			withoutBaseOpts:    false,
			expected:           nil,
			expectedFailed:     false,
			expectedOperations: noOperations,
		},
	}
}

// untouchedExpireTestCases returns the test cases of the expiration for the
// MantleBackups that the reconciler must not touch. skippedOpts make the MantleBackup
// fail the ownership guard of the role.
func untouchedExpireTestCases(skippedOpts []optionMB) []expireTestCase {
	return []expireTestCase{
		{
			name:               "does not delete the expired backup that is not managed",
			opts:               []optionMB{mbExpired(), mbWithClusterIDLabel(otherCephClusterID)},
			withoutBaseOpts:    false,
			expected:           reconcile.Succeeded(),
			expectedFailed:     false,
			expectedOperations: noOperations,
		},
		{
			name:               "does not delete the expired backup that the ownership guard skips",
			opts:               append([]optionMB{mbExpired()}, skippedOpts...),
			withoutBaseOpts:    true,
			expected:           reconcile.Succeeded(),
			expectedFailed:     false,
			expectedOperations: noOperations,
		},
	}
}

// testExpire checks that the reconciler deletes an expired MantleBackup and schedules
// the expiration of one that has not expired yet, only when it may touch the
// MantleBackup. baseOpts are applied to the MantleBackups so that they pass the
// ownership guard of the role, and skippedOpts make them fail it.
func testExpire(
	t *testing.T,
	newReconciler func() (mbReconciler, *domain.ReconcilerOperations),
	baseOpts []optionMB,
	skippedOpts []optionMB,
) {
	t.Helper()

	for _, testCase := range append(expireTestCases(), untouchedExpireTestCases(skippedOpts)...) {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			// Arrange
			opts := testCase.opts
			if !testCase.withoutBaseOpts {
				opts = append(slices.Clone(baseOpts), testCase.opts...)
			}

			reconciler, operations := newReconciler()
			backup := newMB(opts...)
			origBackup := backup.DeepCopy()

			// Act
			var result *reconcile.Result
			if backup.DeletionTimestamp.IsZero() {
				result = reconciler.Provision(t.Context(), backup)
			} else {
				result = reconciler.Finalize(t.Context(), backup)
			}

			// Assert
			switch {
			case testCase.expectedFailed:
				_, err := result.ToCtrlResult()
				require.Error(t, err)
			case testCase.expected == nil:
				require.Equal(t, reconcile.ContinueWithLegacyReconcile(), result)
			default:
				require.Equal(t, testCase.expected, result)
			}

			require.Equal(t, testCase.expectedOperations(backup), operations.TakeAll())
			require.Equal(t, origBackup, backup)
		})
	}
}
