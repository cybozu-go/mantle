package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// MantleBackupConfigSpec defines the desired state of MantleBackupConfig
type MantleBackupConfigSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// pvc specifies backup target PVC
	//+kubebuilder:validation:XValidation:message="spec.pvc is immutable",rule="self == oldSelf"
	// +kubebuilder:validation:MinLength=1
	// +required
	PVC string `json:"pvc,omitempty"`

	// schedule specifies when to take backups, in the cron format "<minute> <hour> * * *"
	//+kubebuilder:validation:Pattern:=^\s*([0-5]?[0-9])\s+(0?[0-9]|1[0-9]|2[0-3])\s+\*\s+\*\s+\*\s*$
	// +kubebuilder:validation:MinLength=1
	// +required
	Schedule string `json:"schedule,omitempty"`

	// NOTE: we CANNOT use metav1.Duration for Expire due to an unresolved k8s bug.
	// See https://github.com/kubernetes/apiextensions-apiserver/issues/56 for the details.

	// expire specifies the expiration duration of the backups
	//+kubebuilder:validation:Format:="duration"
	//+kubebuilder:validation:XValidation:message="expire must be >= 1d",rule="self >= duration('24h')"
	//+kubebuilder:validation:XValidation:message="expire must be <= 15d",rule="self <= duration('360h')"
	// +kubebuilder:validation:MinLength=1
	// +required
	Expire string `json:"expire,omitempty"`

	// transferCompression is an experimental field that specifies the compression format used for data transferred from the primary to the secondary. This field may be removed or changed in a future release.
	//+kubebuilder:validation:Pattern=^(|zstd)$
	// +optional
	TransferCompression string `json:"transferCompression,omitempty"`

	// suspend specifies whether to stop taking new backups
	//+kubebuilder:default:=false
	// +optional
	Suspend bool `json:"suspend,omitempty"`
}

// MantleBackupConfigStatus defines the observed state of MantleBackupConfig
type MantleBackupConfigStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file
}

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status
//+kubebuilder:resource:shortName=mbc
//+kubebuilder:printcolumn:name="PVC",type="string",JSONPath=".spec.pvc"
//+kubebuilder:printcolumn:name="Schedule",type="string",JSONPath=".spec.schedule"
//+kubebuilder:printcolumn:name="Expire",type="string",JSONPath=".spec.expire"
//+kubebuilder:printcolumn:name="Suspend",type="boolean",JSONPath=".spec.suspend"
//+kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// MantleBackupConfig is the Schema for the mantlebackupconfigs API
type MantleBackupConfig struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec defines the desired state of MantleBackupConfig.
	// +optional
	Spec MantleBackupConfigSpec `json:"spec,omitempty"`

	// status defines the observed state of MantleBackupConfig.
	// +optional
	Status MantleBackupConfigStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// MantleBackupConfigList contains a list of MantleBackupConfig
type MantleBackupConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MantleBackupConfig `json:"items"`
}
