package v1_test

import (
	"testing"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/test/util"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// TestCRDValidation_RejectRemovingSpec checks that removing spec of MantleBackup and
// MantleBackupConfig is rejected. If it were allowed, the immutable fields could be changed.
func TestCRDValidation_RejectRemovingSpec(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name   string
		object client.Object
	}{
		{
			name: "MantleBackup",
			object: &mantlev1.MantleBackup{
				ObjectMeta: metav1.ObjectMeta{
					Name:      util.GetUniqueName("mb-"),
					Namespace: metav1.NamespaceDefault,
				},
				Spec: mantlev1.MantleBackupSpec{
					PVC:    "pvc-name",
					Expire: "2w",
				},
			},
		},
		{
			name: "MantleBackupConfig",
			object: &mantlev1.MantleBackupConfig{
				ObjectMeta: metav1.ObjectMeta{
					Name:      util.GetUniqueName("mbc-"),
					Namespace: metav1.NamespaceDefault,
				},
				Spec: mantlev1.MantleBackupConfigSpec{
					PVC:      "pvc-name",
					Schedule: "0 0 * * *",
					Expire:   "2w",
				},
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			// Arrange
			err := k8sClient.Create(t.Context(), testCase.object)
			require.NoError(t, err)

			// Act
			err = k8sClient.Patch(t.Context(), testCase.object,
				client.RawPatch(types.MergePatchType, []byte(`{"spec":null}`)))

			// Assert
			require.ErrorContains(t, err, "spec: Required value")
		})
	}
}
