package v1

import (
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// MantleBackupSpec defines the desired state of MantleBackup
// +kubebuilder:validation:XValidation:message="spec.transferCompression is immutable",rule="(has(self.transferCompression) ? self.transferCompression : \"\") == (has(oldSelf.transferCompression) ? oldSelf.transferCompression : \"\")"
type MantleBackupSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// 'pvc' specifies backup target PVC
	// +kubebuilder:validation:Required
	PVC string `json:"pvc,omitempty"`

	// NOTE: we CANNOT use metav1.Duration for Expire due to an unresolved k8s bug.
	// See https://github.com/kubernetes/apiextensions-apiserver/issues/56 for the details.

	// 'expire' specifies the expiration duration of the backup
	//+kubebuilder:validation:Format:="duration"
	//+kubebuilder:validation:XValidation:message="expire must be >= 1d",rule="self >= duration('24h')"
	//+kubebuilder:validation:XValidation:message="expire must be <= 15d",rule="self <= duration('360h')"
	//+kubebuilder:validation:XValidation:message="spec.expire is immutable",rule="self == oldSelf"
	Expire string `json:"expire"`

	// 'transferCompression' is an experimental field that specifies the compression format used for data transferred from the primary to the secondary. This field may be removed or changed in a future release.
	//+kubebuilder:validation:Pattern=^(|zstd)$
	TransferCompression string `json:"transferCompression,omitempty"`
}

// MantleBackupStatus defines the observed state of MantleBackup
type MantleBackupStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// 'createdAt' specifies the creation date and time
	CreatedAt metav1.Time `json:"createdAt,omitempty"`

	// 'conditions' specifies current backup conditions
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// 'pvcManifest' saving backup target PVC manifests
	PVCManifest string `json:"pvcManifest,omitempty"`
	// 'pvManifest' saving backup target PV manifest
	PVManifest string `json:"pvManifest,omitempty"`

	// 'snapID' indicates SNAPID of `rbd snap ls`
	SnapID *int `json:"snapID,omitempty"`

	// 'snapSize' indicates SIZE of `rbd snap ls`
	SnapSize *int64 `json:"snapSize,omitempty"`

	// 'transferPartSize' indicates the size of each part of the data transferred
	// from the primary to the secondary.
	// Some jobs read the part size from this field rather than directly from the
	// mantle-controller command-line argument. This ensures that the part size
	// does not change while these jobs for a given MantleBackup are running.
	TransferPartSize *resource.Quantity `json:"transferPartSize,omitempty"`
}

const (
	BackupConditionSnapshotCaptured = "SnapshotCaptured"
	BackupConditionSyncedToRemote   = "SyncedToRemote"
	BackupConditionVerified         = "Verified"

	// Reasons for ConditionSnapshotCaptured
	ConditionReasonSnapshotCapturedNoProblem = "NoProblem"
	// Reasons for ConditionSyncedToRemote
	ConditionReasonSyncedToRemoteNoProblem = "NoProblem"
	// Reasons for ConditionVerified
	ConditionReasonVerifiedSuccess = "VerificationJobSuccess"
	ConditionReasonVerifiedFailed  = "VerificationJobFailed"
)

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status
//+kubebuilder:resource:shortName=mb
//+kubebuilder:selectablefield:JSONPath=`.spec.pvc`
//+kubebuilder:printcolumn:name="PVC",type="string",JSONPath=".spec.pvc"
//+kubebuilder:printcolumn:name="Expire",type="string",JSONPath=".spec.expire"
//+kubebuilder:printcolumn:name="SnapshotCaptured",type="string",JSONPath=".status.conditions[?(@.type=='SnapshotCaptured')].status"
//+kubebuilder:printcolumn:name="SyncedToRemote",type="string",JSONPath=".status.conditions[?(@.type=='SyncedToRemote')].status"
//+kubebuilder:printcolumn:name="Verified",type="string",JSONPath=".status.conditions[?(@.type=='Verified')].status"
//+kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MantleBackup is the Schema for the mantlebackups API
type MantleBackup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// NOTE: spec must be required. Otherwise, the immutable fields could be changed by
	// removing spec and adding it again.

	//+kubebuilder:validation:Required
	Spec   MantleBackupSpec   `json:"spec,omitempty"`
	Status MantleBackupStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// MantleBackupList contains a list of MantleBackup
type MantleBackupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MantleBackup `json:"items"`
}

func (m *MantleBackup) IsSnapshotCaptured() bool {
	return meta.IsStatusConditionTrue(m.Status.Conditions, BackupConditionSnapshotCaptured)
}

func (m *MantleBackup) IsSynced() bool {
	return meta.IsStatusConditionTrue(m.Status.Conditions, BackupConditionSyncedToRemote)
}

func (m *MantleBackup) IsVerifiedTrue() bool {
	return meta.IsStatusConditionTrue(m.Status.Conditions, BackupConditionVerified)
}

func (m *MantleBackup) IsVerifiedFalse() bool {
	return meta.IsStatusConditionFalse(m.Status.Conditions, BackupConditionVerified)
}
