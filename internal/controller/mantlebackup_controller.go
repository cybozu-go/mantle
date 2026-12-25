package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	_ "embed"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/internal/ceph"
	"github.com/cybozu-go/mantle/internal/controller/domain"
	"github.com/cybozu-go/mantle/internal/controller/infra"
	"github.com/cybozu-go/mantle/internal/controller/internal/objectstorage"
	"github.com/cybozu-go/mantle/internal/controller/internal/reconcile"
	"github.com/cybozu-go/mantle/internal/controller/metrics"
	"github.com/cybozu-go/mantle/internal/controller/usecase"
	"github.com/cybozu-go/mantle/pkg/controller/proto"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/time/rate"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	aerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/kube-openapi/pkg/validation/strfmt"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	ctrlreconcile "sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

const (
	MantleBackupFinalizerName = "mantlebackup.mantle.cybozu.io/finalizer"
	backupPVCUIDIndex         = "mantlebackup.pvcUID"

	labelLocalBackupTargetPVCUID  = "mantle.cybozu.io/local-backup-target-pvc-uid"
	labelRemoteBackupTargetPVCUID = "mantle.cybozu.io/remote-backup-target-pvc-uid"
	LabelBackupPriority           = "mantle.cybozu.io/backup-priority"
	labelBackupPriorityHigh       = "high"
	MantleBackupConfigUID         = "mantle.cybozu.io/mbc-uid"
	labelAppNameKey               = "app.kubernetes.io/name"
	labelComponentKey             = "app.kubernetes.io/component"
	labelAppNameValue             = "mantle"
	labelComponentExportData      = "export-data"
	labelComponentExportJob       = "export-job"
	labelComponentUploadJob       = "upload-job"
	labelComponentImportJob       = "import-job"
	labelComponentVerifyJob       = "verify-job"
	labelComponentVerifyVolume    = "verify-volume"
	labelComponentZeroOutJob      = "zeroout-job"
	labelComponentZeroOutVolume   = "zeroout-volume"
	annotDiffFrom                 = "mantle.cybozu.io/diff-from"
	annotDiffTo                   = "mantle.cybozu.io/diff-to"
	annotRetainIfExpired          = "mantle.cybozu.io/retain-if-expired"
	annotRetainIfExpiredValue     = "true"
	annotSyncMode                 = "mantle.cybozu.io/sync-mode"

	MantleExportJobPrefix     = "mantle-export-"
	MantleUploadJobPrefix     = "mantle-upload-"
	MantleExportDataPVCPrefix = "mantle-export-"
	MantleImportJobPrefix     = "mantle-import-"
	mantleVerifyImagePrefix   = "mantle-verify-"
	MantleVerifyJobPrefix     = "mantle-verify-"
	mantleVerifyPVCPrefix     = "mantle-verify-"
	mantleVerifyPVPrefix      = "mantle-verify-"
	MantleZeroOutJobPrefix    = "mantle-zeroout-"
	MantleZeroOutPVCPrefix    = "mantle-zeroout-"
	MantleZeroOutPVPrefix     = "mantle-zeroout-"

	syncModeFull            = "full"
	syncModeIncremental     = "incremental"
	transferCompressionZstd = "zstd"

	EnvExportJobScript = "EXPORT_JOB_SCRIPT"
	EnvUploadJobScript = "UPLOAD_JOB_SCRIPT"
	EnvImportJobScript = "IMPORT_JOB_SCRIPT"

	nonRootFSGroup = int64(10000)
	nonRootGroupID = int64(10000)
	nonRootUserID  = int64(10000)
)

// Names reused in the Pod specs and the PV attributes.
const (
	bashPath               = "/bin/bash"
	rookCephMonName        = "rook-ceph-mon"
	envPartNum             = "PART_NUM"
	envTransferCompression = "TRANSFER_COMPRESSION"
	envAWSAccessKeyID      = "AWS_ACCESS_KEY_ID"
	envAWSSecretAccessKey  = "AWS_SECRET_ACCESS_KEY"
	volumeCephConfig       = "ceph-config"
	volumeMonEndpoint      = "mon-endpoint-volume"
	volumeCephAdminSecret  = "ceph-admin-secret"
	volumeToStore          = "volume-to-store"
	volumeCACert           = "ca-cert"
	staticVolumeValue      = "true"
)

var (
	//go:embed script/job-export.sh
	EmbedJobExportScript string
	//go:embed script/job-upload.sh
	EmbedJobUploadScript string
	//go:embed script/job-import.sh
	EmbedJobImportScript string
)

type ObjectStorageSettings struct {
	CACertConfigMap *string
	CACertKey       *string
	BucketName      string
	Endpoint        string
}

type ProxySettings struct {
	HttpProxy  string
	HttpsProxy string
	NoProxy    string
}

// MantleBackupReconciler reconciles a MantleBackup object.
type MantleBackupReconciler struct {
	client.Client
	Scheme                 *runtime.Scheme
	ceph                   ceph.CephCmd
	managedCephClusterID   string
	role                   string
	primarySettings        *PrimarySettings   // This should be non-nil if and only if role equals 'primary'.
	secondarySettings      *SecondarySettings // This should be non-nil if and only if role equals 'secondary'.
	expireQueueCh          chan event.GenericEvent
	podImage               string
	envSecret              string
	objectStorageSettings  *ObjectStorageSettings // This should be non-nil if and only if role equals 'primary' or 'secondary'.
	objectStorageClient    objectstorage.Bucket
	proxySettings          *ProxySettings
	backupTransferPartSize resource.Quantity
	jobPodLabels           map[string]string // The labels added to the Pods of the Jobs created by this reconciler.

	exportedDiffSizeCache map[types.UID]exportedDiffSizeCacheEntry

	reconcileMBStandalone *usecase.ReconcileMBStandalone
	reconcileMBPrimary    *usecase.ReconcileMBPrimary
	reconcileMBSecondary  *usecase.ReconcileMBSecondary
}

type exportedDiffSizeCacheEntry struct {
	largestPartNum int
	totalSize      int64
}

func InitSlowRequeueAfter() error {
	return reconcile.InitSlowRequeueAfter()
}

// NewMantleBackupReconciler returns NodeReconciler.
func NewMantleBackupReconciler(
	client client.Client,
	scheme *runtime.Scheme,
	managedCephClusterID,
	role string,
	primarySettings *PrimarySettings,
	secondarySettings *SecondarySettings,
	podImage string,
	envSecret string,
	objectStorageSettings *ObjectStorageSettings,
	proxySettings *ProxySettings,
	backupTransferPartSize resource.Quantity,
	jobPodLabels map[string]string,
) *MantleBackupReconciler {
	k8sClient := infra.NewKubernetesClient(client)

	return &MantleBackupReconciler{
		Client:                 client,
		Scheme:                 scheme,
		ceph:                   ceph.NewCephCmd(),
		managedCephClusterID:   managedCephClusterID,
		role:                   role,
		primarySettings:        primarySettings,
		secondarySettings:      secondarySettings,
		expireQueueCh:          make(chan event.GenericEvent),
		podImage:               podImage,
		envSecret:              envSecret,
		objectStorageSettings:  objectStorageSettings,
		proxySettings:          proxySettings,
		backupTransferPartSize: backupTransferPartSize,
		jobPodLabels:           jobPodLabels,
		exportedDiffSizeCache:  map[types.UID]exportedDiffSizeCacheEntry{},
		reconcileMBStandalone:  usecase.NewReconcileMBStandalone(k8sClient, managedCephClusterID),
		reconcileMBPrimary:     usecase.NewReconcileMBPrimary(k8sClient, managedCephClusterID),
		reconcileMBSecondary:   usecase.NewReconcileMBSecondary(k8sClient, managedCephClusterID),
	}
}

func (r *MantleBackupReconciler) removeRBDSnapshot(ctx context.Context, poolName, imageName, snapshotName string) *reconcile.Result {
	logger := log.FromContext(ctx)
	var imageID string
	imageNames, err := r.ceph.RBDLs(poolName)
	if err != nil {
		return reconcile.Failed("failed to list RBD images: %w", err)
	}
	if slices.Contains(imageNames, imageName) {
		info, err := r.ceph.RBDInfo(poolName, imageName)
		if err != nil {
			return reconcile.Failed("failed to get RBD info: %w", err)
		}
		imageID = info.ID
	} else {
		trashList, err := r.ceph.RBDTrashLs(poolName)
		if err != nil {
			return reconcile.Failed("failed to list RBD trash: %w", err)
		}
		for _, trash := range trashList {
			if trash.Name == imageName {
				imageID = trash.ID

				break
			}
		}
		// If the image is not found in both active images and trash, it means the snapshot has already been removed, so it returns nil to allow finalization to proceed without error.
		if len(imageID) == 0 {
			logger.Info("rbd image not found, assuming snapshot has already been removed", "poolName", poolName, "imageName", imageName, "snapshotName", snapshotName)

			return nil
		}
	}

	rmErr := r.ceph.RBDSnapRm(poolName, imageID, snapshotName)
	if rmErr != nil {
		snapshots, lsErr := r.ceph.RBDSnapLsByID(poolName, imageID)
		if lsErr != nil {
			return reconcile.Failed("failed to ensure rbd snapshot is removed: %s/%s@%s: %w", poolName, imageID, snapshotName, errors.Join(rmErr, lsErr))
		}
		for _, snap := range snapshots {
			if snap.Name == snapshotName {
				return reconcile.Failed("failed to remove rbd snapshot: %w", rmErr)
			}
		}
		logger.Info("rbd snapshot has already been removed", "poolName", poolName, "imageName", imageName, "snapshotName", snapshotName)

		return nil
	}

	return nil
}

func (r *MantleBackupReconciler) removeRBDSnapshotFromBackup(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) *reconcile.Result {
	if backup.Status.PVManifest == "" {
		return nil
	}
	pool, image, result := r.getPoolAndImageFromStatusPVManifest(backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get pool and image from PV manifest")
	}

	return r.removeRBDSnapshot(ctx, pool, image, backup.Name)
}

func (r *MantleBackupReconciler) createRBDSnapshot(
	ctx context.Context, poolName, imageName string, backup *mantlev1.MantleBackup,
) (*ceph.RBDSnapshot, *reconcile.Result) {
	logger := log.FromContext(ctx)
	createErr := r.ceph.RBDSnapCreate(poolName, imageName, backup.Name)
	snap, findErr := ceph.FindRBDSnapshot(r.ceph, poolName, imageName, backup.Name)
	if findErr != nil {
		logger.Error(errors.Join(createErr, findErr), "failed to find rbd snapshot")

		return nil, reconcile.Failed("failed to find rbd snapshot: %w", errors.Join(createErr, findErr))
	}

	return snap, nil
}

func (r *MantleBackupReconciler) checkPVCBound(ctx context.Context, pvc *corev1.PersistentVolumeClaim) *reconcile.Result {
	logger := log.FromContext(ctx)
	if pvc.Status.Phase != corev1.ClaimBound {
		if pvc.Status.Phase == corev1.ClaimPending {
			logger.Info("waiting for the PVC to be bound", "pvc", pvc.GetName())

			return reconcile.Requeue()
		} else {
			logger.Info("PVC phase is neither bound nor pending", "status.phase", pvc.Status.Phase)

			return reconcile.Failed("PVC phase is neither bound nor pending (status.phase: %s)", pvc.Status.Phase)
		}
	}

	return nil
}

type snapshotTarget struct {
	pvc       *corev1.PersistentVolumeClaim
	pv        *corev1.PersistentVolume
	imageName string
	poolName  string
}

func (r *MantleBackupReconciler) getSnapshotTarget(ctx context.Context, backup *mantlev1.MantleBackup) (
	*snapshotTarget,
	*reconcile.Result,
) {
	logger := log.FromContext(ctx)
	pvcNamespace := backup.Namespace
	pvcName := backup.Spec.PVC
	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, types.NamespacedName{Namespace: pvcNamespace, Name: pvcName}, &pvc); err != nil {
		if aerrors.IsNotFound(err) {
			logger.Info("waiting for the PVC to be created", "pvc", pvcName)

			return nil, reconcile.Requeue()
		}

		logger.Error(err, "failed to get PVC", "pvc", pvcName)

		return nil, reconcile.Failed("failed to get PVC(%s/%s): %w", pvcNamespace, pvcName, err)
	}

	// Return an error if the PVC has been re-created after the first call.
	if uid, ok := backup.GetLabels()[labelLocalBackupTargetPVCUID]; ok && uid != string(pvc.GetUID()) {
		return nil, reconcile.Failed("PVC UID does not match the backup target")
	}

	if result := r.checkPVCBound(ctx, &pvc); result.ShouldReturn() {
		return nil, result.WrapIfError("failed to check the PVC bound")
	}

	pvName := pvc.Spec.VolumeName
	var pv corev1.PersistentVolume
	if err := r.Get(ctx, types.NamespacedName{Name: pvName}, &pv); err != nil {
		logger.Error(err, "failed to get PV", "pv", pvName, "pvc", pvcName)

		return nil, reconcile.Failed("failed to get PV: %w", err)
	}

	imageName, ok := pv.Spec.CSI.VolumeAttributes["imageName"]
	if !ok {
		return nil, reconcile.Failed("failed to get imageName from PV")
	}
	poolName, ok := pv.Spec.CSI.VolumeAttributes["pool"]
	if !ok {
		return nil, reconcile.Failed("failed to get pool from PV")
	}

	return &snapshotTarget{&pvc, &pv, imageName, poolName}, nil
}

// expire deletes the backup if expired, or schedules deletion via expireQueueCh if not yet.
func (r *MantleBackupReconciler) expire(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	logger := log.FromContext(ctx)
	if backup.Status.CreatedAt.IsZero() {
		// the RBD snapshot has not be taken yet, do nothing.
		return nil
	}

	if !backup.DeletionTimestamp.IsZero() {
		// DeletionTimestamp is already set; let the caller handle finalization.
		return nil
	}

	if v, ok := backup.Annotations[annotRetainIfExpired]; ok && v == annotRetainIfExpiredValue {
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
		// already expired, delete it immediately.
		logger.Info("delete expired backup", "createdAt", backup.Status.CreatedAt, "expire", expire)

		if err := r.Delete(ctx, backup); err != nil && !aerrors.IsNotFound(err) {
			return reconcile.Failed("failed to delete expired backup: %w", err)
		}

		return reconcile.Succeeded()
	}

	// not expired yet. schedule deletion.
	// The event may be sent many times, but it is safe because workqueue AddAfter
	// deduplicates events for same object.
	r.expireQueueCh <- event.GenericEvent{
		Object: backup,
	}

	return nil
}

//+kubebuilder:rbac:groups=mantle.cybozu.io,resources=mantlebackups,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=mantle.cybozu.io,resources=mantlebackups/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=mantle.cybozu.io,resources=mantlebackupconfigs,verbs=list;watch
//+kubebuilder:rbac:groups=mantle.cybozu.io,resources=mantlebackups/finalizers,verbs=update
//+kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch
//+kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch
//+kubebuilder:rbac:groups=core,resources=pods,verbs=deletecollection
//+kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
//+kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch
//+kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch
//+kubebuilder:rbac:groups="batch",resources=jobs,verbs=get;list;watch;create;update;patch;delete

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the MantleBackup object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.16.3/pkg/reconcile
func (r *MantleBackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	var backup mantlev1.MantleBackup

	if err := r.Get(ctx, req.NamespacedName, &backup); err != nil {
		if aerrors.IsNotFound(err) {
			logger.Info("MantleBackup is not found", "error", err)

			return ctrl.Result{}, nil
		}
		logger.Error(err, "failed to get MantleBackup")

		return ctrl.Result{}, err
	}

	logger = logger.WithValues("backupUID", string(backup.GetUID()))
	ctx = log.IntoContext(ctx, logger)

	var result *reconcile.Result

	switch r.role {
	case RoleStandalone:
		result = r.reconcileMBStandalone.Run(ctx, req.NamespacedName)
	case RolePrimary:
		result = r.reconcileMBPrimary.Run(ctx, req.NamespacedName)
	case RoleSecondary:
		result = r.reconcileMBSecondary.Run(ctx, req.NamespacedName)
	default:
		panic("unreachable")
	}

	if !result.ShouldContinueWithLegacyReconcile() {
		return result.ToCtrlResult()
	}

	switch r.role {
	case RoleStandalone:
		return r.reconcileAsStandalone(ctx, &backup).ToCtrlResult()
	case RolePrimary:
		return r.reconcileAsPrimary(ctx, &backup).ToCtrlResult()
	case RoleSecondary:
		return r.reconcileAsSecondary(ctx, &backup).ToCtrlResult()
	}

	panic("unreachable")
}

func (r *MantleBackupReconciler) reconcileLocalBackup(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	logger := log.FromContext(ctx)

	if result := r.expire(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to expire backup")
	}

	if !backup.DeletionTimestamp.IsZero() {
		return r.finalizeStandalone(ctx, backup)
	}

	target, result := r.getSnapshotTarget(ctx, backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get snapshot target")
	}

	updated := false
	if backup.Labels == nil {
		backup.Labels = make(map[string]string)
	}
	if _, ok := backup.Labels[domain.LabelClusterID]; !ok {
		backup.Labels[domain.LabelClusterID] = r.managedCephClusterID
		updated = true
	}
	// Attach local-backup-target-pvc-uid label before trying to create a RBD
	// snapshot corresponding to the given MantleBackup, so that we can make
	// sure that every MantleBackup that has a RBD snapshot is labelled with
	// local-backup-target-pvc-uid.
	if _, ok := backup.Labels[labelLocalBackupTargetPVCUID]; !ok {
		backup.Labels[labelLocalBackupTargetPVCUID] = string(target.pvc.GetUID())
		updated = true
	}
	if controllerutil.AddFinalizer(backup, MantleBackupFinalizerName) {
		updated = true
	}

	if updated {
		if err := r.Update(ctx, backup); err != nil {
			logger.Error(err, "failed to update MantleBackup")

			return reconcile.Failed("failed to update MantleBackup: %w", err)
		}
	}

	if !backup.IsSnapshotCaptured() {
		if result := r.provisionRBDSnapshot(ctx, backup, target); result.ShouldReturn() {
			return result.WrapIfError("failed to provision RBD snapshot")
		}
	}

	return nil
}

func (r *MantleBackupReconciler) reconcileAsStandalone(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	defer r.updateBackupTimestampMetrics(ctx, backup)

	if result := r.reconcileLocalBackup(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to reconcile local backup")
	}

	if !backup.DeletionTimestamp.IsZero() {
		return reconcile.Succeeded()
	}

	if !backup.IsVerifiedTrue() && !backup.IsVerifiedFalse() {
		if result := r.verify(ctx, backup); result.ShouldReturn() {
			return result.WrapIfError("failed to verify backup")
		}

		return reconcile.Requeue()
	}

	return r.primaryCleanup(ctx, backup)
}

func (r *MantleBackupReconciler) reconcileAsPrimary(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	defer r.updateBackupTimestampMetrics(ctx, backup)

	if result := r.reconcileLocalBackup(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to reconcile local backup")
	}

	if !backup.DeletionTimestamp.IsZero() {
		return reconcile.Succeeded()
	}

	// Restore the metric after a controller restart. startUpload also calls Set(), but
	// the replicate path below may return early before reaching startUpload, so we also
	// set it here, which is always reached. Failures are only logged, not returned, so
	// that a transient object storage error while collecting this observability metric
	// does not block verification, replication, or cleanup.
	if largestCompletedUploadPartNum, err := r.getLargestCompletedUploadPartNum(ctx, backup); err != nil {
		log.FromContext(ctx).Error(err, "failed to get largest completed upload part number")
	} else if err := r.setExportedDiffSizeMetric(ctx, backup, largestCompletedUploadPartNum); err != nil {
		log.FromContext(ctx).Error(err, "failed to set exported diff size metric")
	}

	if !backup.IsVerifiedTrue() && !backup.IsVerifiedFalse() {
		if result := r.verify(ctx, backup); result.ShouldReturn() {
			return result.WrapIfError("failed to verify backup")
		}
	}

	if !backup.IsSynced() {
		if err := r.syncPriorityLabelFromMBC(ctx, backup); err != nil {
			return reconcile.Failed("failed to sync priority label from MantleBackupConfig: %w", err)
		}

		if result := r.replicate(ctx, backup); result.ShouldReturn() {
			return result.WrapIfError("failed to replicate backup")
		}
	}

	if (!backup.IsVerifiedTrue() && !backup.IsVerifiedFalse()) || !backup.IsSynced() {
		return reconcile.Requeue()
	}

	return r.primaryCleanup(ctx, backup)
}

// syncPriorityLabelFromMBC patches backup's priority label to match its
// MantleBackupConfig's current one, keeping it current even when the config's
// priority changes after backup was created. This has no effect on MantleBackups
// without a MantleBackupConfigUID label (created before it existed) or whose
// MantleBackupConfig has since been deleted.
func (r *MantleBackupReconciler) syncPriorityLabelFromMBC(
	ctx context.Context, backup *mantlev1.MantleBackup,
) error {
	mbcUID, ok := backup.GetLabels()[MantleBackupConfigUID]
	if !ok {
		return nil
	}

	var mbcList mantlev1.MantleBackupConfigList
	if err := r.List(ctx, &mbcList, client.InNamespace(backup.GetNamespace()),
		client.MatchingFields{".metadata.uid": mbcUID}); err != nil {
		return fmt.Errorf("failed to list MantleBackupConfig resources: %s: %w", backup.GetNamespace(), err)
	}
	if len(mbcList.Items) == 0 {
		return nil
	}
	mbc := &mbcList.Items[0]

	priority, mbcHasPriority := mbc.GetLabels()[LabelBackupPriority]
	current, backupHasPriority := backup.GetLabels()[LabelBackupPriority]
	if mbcHasPriority == backupHasPriority && priority == current {
		return nil
	}

	newBackup := backup.DeepCopy()
	if newBackup.Labels == nil {
		newBackup.Labels = map[string]string{}
	}
	if mbcHasPriority {
		newBackup.Labels[LabelBackupPriority] = priority
	} else {
		delete(newBackup.Labels, LabelBackupPriority)
	}
	if err := r.Patch(ctx, newBackup, client.MergeFrom(backup)); err != nil {
		return fmt.Errorf("failed to patch priority label from MantleBackupConfig: %w", err)
	}
	backup.Labels = newBackup.Labels

	return nil
}

// shouldWaitForHigherPriorityBackup reports whether backup should wait for a higher
// priority one to finish syncing to the secondary before starting its own sync.
// A backup that currently holds export data PVCs never waits: see
// doesMantleBackupHoldExportDataPVC for the reason.
func (r *MantleBackupReconciler) shouldWaitForHigherPriorityBackup(
	ctx context.Context, backup *mantlev1.MantleBackup,
) (bool, error) {
	if isHighPriority(backup) {
		return false, nil
	}

	if hold, err := r.doesMantleBackupHoldExportDataPVC(ctx, backup); err != nil {
		return false, err
	} else if hold {
		return false, nil
	}

	higherPriorityBackups, err := r.listHigherPriorityBackups(ctx)
	if err != nil {
		return false, err
	}

	pvcUID, hasPVC := backup.GetLabels()[labelLocalBackupTargetPVCUID]
	wait := false
	for _, b := range higherPriorityBackups {
		if b.IsSynced() {
			continue
		}
		if hasPVC && b.GetLabels()[labelLocalBackupTargetPVCUID] == pvcUID {
			return false, nil
		}

		wait = true
	}

	return wait, nil
}

// shouldWaitForHigherPriorityImport is the secondary-side counterpart of
// shouldWaitForHigherPriorityBackup. It checks SnapshotCaptured, which on the secondary
// means import has completed, because SyncedToRemote is only ever set on the primary.
func (r *MantleBackupReconciler) shouldWaitForHigherPriorityImport(
	ctx context.Context, backup *mantlev1.MantleBackup,
) (bool, error) {
	if isHighPriority(backup) {
		return false, nil
	}

	higherPriorityBackups, err := r.listHigherPriorityBackups(ctx)
	if err != nil {
		return false, err
	}

	pvcUID, hasPVC := backup.GetLabels()[labelLocalBackupTargetPVCUID]
	wait := false
	for _, b := range higherPriorityBackups {
		if b.IsSnapshotCaptured() {
			continue
		}
		if hasPVC && b.GetLabels()[labelLocalBackupTargetPVCUID] == pvcUID {
			return false, nil
		}

		wait = true
	}

	return wait, nil
}

func isHighPriority(backup *mantlev1.MantleBackup) bool {
	return backup.GetLabels()[LabelBackupPriority] == labelBackupPriorityHigh
}

func backupPVCUIDIndexValues(obj client.Object) []string {
	uid, ok := obj.GetLabels()[labelLocalBackupTargetPVCUID]
	if !ok {
		return nil
	}

	return []string{uid}
}

func (r *MantleBackupReconciler) listMantleBackupsByPVCUID(
	ctx context.Context, pvcUID string,
) ([]mantlev1.MantleBackup, error) {
	var backupList mantlev1.MantleBackupList
	if err := r.List(ctx, &backupList, client.MatchingFields{backupPVCUIDIndex: pvcUID}); err != nil {
		return nil, fmt.Errorf("failed to list MantleBackup resources for the same PVC: %w", err)
	}

	return backupList.Items, nil
}

// updateBackupTimestampMetrics recomputes the timestamp metrics of backup's PVC from
// all of its MantleBackups, so that they converge after stale cache reads and restarts.
func (r *MantleBackupReconciler) updateBackupTimestampMetrics(ctx context.Context, backup *mantlev1.MantleBackup) {
	pvcUID, ok := backup.GetLabels()[labelLocalBackupTargetPVCUID]
	if !ok {
		return
	}

	// Keep old MantleBackups from reverting the values after the PVC is re-created or deleted.
	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, types.NamespacedName{Namespace: backup.GetNamespace(), Name: backup.Spec.PVC}, &pvc); err != nil {
		if !aerrors.IsNotFound(err) {
			log.FromContext(ctx).Error(err, "failed to update backup timestamp metrics")
		}

		return
	}
	if string(pvc.GetUID()) != pvcUID {
		return
	}

	backups, err := r.listMantleBackupsByPVCUID(ctx, pvcUID)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to update backup timestamp metrics")

		return
	}

	// MantleBackups received as secondary are skipped, as they are never synced from here.
	// The oldest unsynced one uses the creation time, as mantle_backup_duration_seconds does.
	var lastCreatedAt, lastSnapshotAt, oldestUnsyncedCreatedAt time.Time
	for _, b := range backups {
		if _, ok := b.GetAnnotations()[domain.AnnotRemoteUID]; ok || !b.DeletionTimestamp.IsZero() {
			continue
		}

		creationTime := b.CreationTimestamp.Time
		if creationTime.After(lastCreatedAt) {
			lastCreatedAt = creationTime
		}

		if !b.IsSnapshotCaptured() {
			continue
		}

		if snapshotTime := b.Status.CreatedAt.Time; snapshotTime.After(lastSnapshotAt) {
			lastSnapshotAt = snapshotTime
		}

		if r.role == RolePrimary && !b.IsSynced() {
			if oldestUnsyncedCreatedAt.IsZero() || creationTime.Before(oldestUnsyncedCreatedAt) {
				oldestUnsyncedCreatedAt = creationTime
			}
		}
	}

	metricLabels := prometheus.Labels{
		metrics.LabelPersistentVolumeClaim: backup.Spec.PVC,
		metrics.LabelResourceNamespace:     backup.GetNamespace(),
	}
	metrics.SetOrDeleteTimestamp(metrics.BackupLastCreationTimestampSeconds, metricLabels, lastCreatedAt)
	metrics.SetOrDeleteTimestamp(metrics.BackupLastSnapshotCreationTimestampSeconds, metricLabels, lastSnapshotAt)
	metrics.SetOrDeleteTimestamp(metrics.BackupOldestUnsyncedCreationTimestampSeconds, metricLabels, oldestUnsyncedCreatedAt)
}

// initBackupTimestampMetrics initializes PVC timestamp metrics at startup,
// so they are available before each backup is reconciled.
func (r *MantleBackupReconciler) initBackupTimestampMetrics(ctx context.Context) error {
	var backupList mantlev1.MantleBackupList
	if err := r.List(ctx, &backupList, client.MatchingLabels{domain.LabelClusterID: r.managedCephClusterID}); err != nil {
		return fmt.Errorf("failed to list MantleBackup resources: %w", err)
	}

	seen := sets.New[string]()
	for _, backup := range backupList.Items {
		pvcUID := backup.GetLabels()[labelLocalBackupTargetPVCUID]
		if seen.Has(pvcUID) {
			continue
		}
		seen.Insert(pvcUID)

		r.updateBackupTimestampMetrics(ctx, &backup)
	}

	return nil
}

// listHigherPriorityBackups returns the high priority MantleBackups. MantleBackups
// being deleted are excluded, since they are no longer making progress and would
// make lower priority ones wait for nothing.
func (r *MantleBackupReconciler) listHigherPriorityBackups(
	ctx context.Context,
) ([]mantlev1.MantleBackup, error) {
	var backupList mantlev1.MantleBackupList
	if err := r.List(ctx, &backupList, &client.ListOptions{
		LabelSelector: labels.SelectorFromSet(map[string]string{
			LabelBackupPriority:   labelBackupPriorityHigh,
			domain.LabelClusterID: r.managedCephClusterID,
		}),
	}); err != nil {
		return nil, fmt.Errorf("failed to list high priority MantleBackup resources: %w", err)
	}

	backups := make([]mantlev1.MantleBackup, 0, len(backupList.Items))
	for _, b := range backupList.Items {
		if b.DeletionTimestamp.IsZero() {
			backups = append(backups, b)
		}
	}

	return backups, nil
}

func (r *MantleBackupReconciler) reconcileAsSecondary(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	logger := log.FromContext(ctx)

	if result := r.prepareObjectStorageClient(ctx); result.ShouldReturn() {
		return result.WrapIfError("failed to prepare object storage client")
	}

	if result := r.expire(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to expire backup")
	}

	if !backup.DeletionTimestamp.IsZero() {
		return r.finalizeSecondary(ctx, backup)
	}

	target, result := r.getSnapshotTarget(ctx, backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get snapshot target")
	}

	if !backup.IsSnapshotCaptured() {
		if result := r.startImport(ctx, backup, target); result.ShouldReturn() {
			return result.WrapIfError("failed to start import")
		}
	}

	if backup.IsSnapshotCaptured() && !backup.IsVerifiedTrue() && !backup.IsVerifiedFalse() {
		if result := r.verify(ctx, backup); result.ShouldReturn() {
			return result.WrapIfError("failed to verify backup")
		}
		logger.Info("waiting for the backup to be verified")

		return reconcile.Requeue()
	}

	return r.secondaryCleanup(ctx, backup, true)
}

func scheduleExpire(_ context.Context, evt event.TypedGenericEvent[client.Object], q workqueue.TypedRateLimitingInterface[ctrl.Request]) {
	backup := evt.Object.(*mantlev1.MantleBackup)
	// the parse never fails because expire method checked it.
	expire, _ := strfmt.ParseDuration(backup.Spec.Expire)
	q.AddAfter(
		ctrl.Request{
			NamespacedName: types.NamespacedName{
				Namespace: backup.GetNamespace(),
				Name:      backup.GetName(),
			},
		},
		time.Until(backup.Status.CreatedAt.Add(expire)),
	)
}

func newMantleBackupReconcilerRateLimiter[T comparable]() workqueue.TypedRateLimiter[T] {
	// Use 3 minutes as the max delay for the exponential backoff to speed backups up.
	// The rest is the same as the default rate limiter.
	// cf. https://github.com/kubernetes/client-go/blob/18a1faa115ed571de5af3e8f0f9c02973769ceb3/util/workqueue/default_rate_limiters.go#L50-L56
	return workqueue.NewTypedMaxOfRateLimiter(
		workqueue.NewTypedItemExponentialFailureRateLimiter[T](5*time.Millisecond, 3*time.Minute),
		&workqueue.TypedBucketRateLimiter[T]{Limiter: rate.NewLimiter(rate.Limit(10), 100)},
	)
}

// SetupWithManager sets up the controller with the Manager.
func (r *MantleBackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &mantlev1.MantleBackup{}, backupPVCUIDIndex, backupPVCUIDIndexValues); err != nil {
		return fmt.Errorf("failed to index MantleBackups by PVC UID: %w", err)
	}

	// Ensure zero-value metrics are exported even if no MantleBackup exists.
	metrics.BackupSyncDurationSeconds.With(prometheus.Labels{
		metrics.LabelPersistentVolumeClaim: "",
		metrics.LabelResourceNamespace:     "",
	})
	metrics.BackupSnapshotDurationSeconds.With(prometheus.Labels{
		metrics.LabelPersistentVolumeClaim: "",
		metrics.LabelResourceNamespace:     "",
	})

	if r.role != RoleSecondary {
		if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
			if err := r.initBackupTimestampMetrics(ctx); err != nil {
				log.FromContext(ctx).Error(err, "failed to initialize backup timestamp metrics")
			}

			return nil
		})); err != nil {
			return fmt.Errorf("failed to add the backup timestamp metrics initializer: %w", err)
		}
	}

	if r.role == RolePrimary {
		if err := mgr.Add(newBackupMetricsCollector(mgr.GetCache(), r.managedCephClusterID)); err != nil {
			return fmt.Errorf("failed to add the backup metrics collector: %w", err)
		}
	}

	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.TypedOptions[ctrlreconcile.Request]{
			RateLimiter: newMantleBackupReconcilerRateLimiter[ctrlreconcile.Request](),
		}).
		For(&mantlev1.MantleBackup{}).
		WatchesRawSource(
			source.TypedChannel(r.expireQueueCh, handler.Funcs{GenericFunc: scheduleExpire}),
		).
		Complete(r)
}

func (r *MantleBackupReconciler) replicate(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) *reconcile.Result {
	logger := log.FromContext(ctx)

	if result := r.replicateManifests(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to replicate manifests")
	}
	prepareResult, result := r.prepareForDataSynchronization(ctx, backup, r.primarySettings.Client)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to prepare for data synchronization")
	}

	if prepareResult.isSecondaryMantleBackupSnapshotCaptured {
		if result := r.updateMantleBackupCondition(
			ctx, backup,
			mantlev1.BackupConditionSyncedToRemote,
			metav1.ConditionTrue,
			mantlev1.ConditionReasonSyncedToRemoteNoProblem,
		); result.ShouldReturn() {
			return result.WrapIfError("failed to set SyncedToRemote condition to True")
		}
		logger.Info("succeeded to sync a backup to the remote ceph cluster")

		duration := time.Since(backup.GetCreationTimestamp().Time).Seconds()
		metrics.BackupSyncDurationSeconds.With(prometheus.Labels{
			metrics.LabelPersistentVolumeClaim: backup.Spec.PVC,
			metrics.LabelResourceNamespace:     backup.GetNamespace(),
		}).Observe(duration)

		return reconcile.Requeue()
	}

	// Must run after the cheap already-synced check above: otherwise a low priority
	// backup could never mark itself SyncedToRemote while waiting on unrelated high
	// priority backups.
	if wait, err := r.shouldWaitForHigherPriorityBackup(ctx, backup); err != nil {
		return reconcile.Failed("failed to check backup priority: %w", err)
	} else if wait {
		logger.Info("waiting for higher priority backups to be replicated first")

		return reconcile.SlowRequeue()
	}

	return r.startExportAndUpload(ctx, backup, prepareResult)
}

func (r *MantleBackupReconciler) replicateManifests(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) *reconcile.Result {
	// Unmarshal the PVC manifest stored in the status of the MantleBackup resource.
	var pvc corev1.PersistentVolumeClaim
	if err := json.Unmarshal([]byte(backup.Status.PVCManifest), &pvc); err != nil {
		return reconcile.Failed("failed to unmarshal the PVC stored in the status of the MantleBackup resource: %w", err)
	}

	// Make sure the arguments are valid
	if backup.Status.SnapID == nil {
		return reconcile.Failed("backup.Status.SnapID should not be nil: %s: %s", backup.GetName(), backup.GetNamespace())
	}

	// Primary mantle sends backup data to secondary mantle in ascending snapID order
	// for the following reasons:
	//   - rbd export-diff's --from-snap option requires the source snapshot ID to be
	//     smaller than the destination snapshot ID.
	//   - Sending in order improves data transfer efficiency.
	//   - Keeping the order consistent simplifies the program structure.
	//
	// Requeue if any of the following conditions is met, so that
	// backups are replicated in snapID order:
	// - A preceding backup with a smaller snapID has not been replicated yet.
	// - A backup has no snapID yet (i.e., its snapID is not yet visible
	//   to the controller).
	backupsByPVCUID, err := r.listMantleBackupsByPVCUID(ctx, string(pvc.GetUID()))
	if err != nil {
		return reconcile.Failed("failed to list MantleBackups for the same PVC: %w", err)
	}
	for _, b := range backupsByPVCUID {
		if b.Status.SnapID == nil ||
			*b.Status.SnapID < *backup.Status.SnapID &&
				b.DeletionTimestamp.IsZero() &&
				!b.IsSynced() {
			return reconcile.Requeue()
		}
	}

	// Create a PVC that should be sent to the secondary mantle.
	var pvcSent corev1.PersistentVolumeClaim
	pvcSent.SetName(pvc.GetName())
	pvcSent.SetNamespace(pvc.GetNamespace())
	pvcSent.SetAnnotations(map[string]string{
		domain.AnnotRemoteUID: string(pvc.GetUID()),
	})
	pvcSent.Spec = *pvc.Spec.DeepCopy()
	// Set the size of the PVC sent to the secondary mantle to the size of the
	// snapshot associated with this MantleBackup. If the snapshot were smaller
	// than the PVC sent to the secondary mantle, the volume on the secondary
	// could end up smaller than its PVC size. It might cause unexpected behavior
	// when the volume is used.
	capacity, err := resource.ParseQuantity(strconv.FormatInt(*backup.Status.SnapSize, 10))
	if err != nil {
		return reconcile.Failed("failed to parse quantity: %w", err)
	}
	pvcSent.Spec.Resources = corev1.VolumeResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceStorage: capacity,
		},
	}
	pvcSentJson, err := json.Marshal(pvcSent)
	if err != nil {
		return reconcile.Failed("failed to marshal the PVC to be sent to the secondary mantle: %w", err)
	}

	// Call CreateOrUpdatePVC
	client := r.primarySettings.Client
	resp, err := client.CreateOrUpdatePVC(
		ctx,
		&proto.CreateOrUpdatePVCRequest{
			Pvc: pvcSentJson,
		},
	)
	if err != nil {
		return reconcile.Failed("failed to call CreateOrUpdatePVC: %w", err)
	}

	// Create a MantleBackup that should be sent to the secondary mantle.
	var backupSent mantlev1.MantleBackup
	backupSent.SetName(backup.GetName())
	backupSent.SetNamespace(backup.GetNamespace())
	backupSent.SetAnnotations(map[string]string{
		domain.AnnotRemoteUID: string(backup.GetUID()),
	})
	backupSentLabels := map[string]string{
		domain.LabelClusterID:         r.managedCephClusterID,
		labelLocalBackupTargetPVCUID:  resp.GetUid(),
		labelRemoteBackupTargetPVCUID: string(pvc.GetUID()),
	}
	if priority, ok := backup.GetLabels()[LabelBackupPriority]; ok {
		backupSentLabels[LabelBackupPriority] = priority
	}
	backupSent.SetLabels(backupSentLabels)
	backupSent.SetFinalizers([]string{MantleBackupFinalizerName})
	backupSent.Spec = backup.Spec
	backupSent.Status.CreatedAt = backup.Status.CreatedAt
	backupSent.Status.SnapSize = backup.Status.SnapSize
	backupSent.Status.TransferPartSize = backup.Status.TransferPartSize
	backupSentJson, err := json.Marshal(backupSent)
	if err != nil {
		return reconcile.Failed("failed to marshal the MantleBackup to be sent to the secondary mantle: %w", err)
	}

	// Call CreateMantleBackup.
	if _, err := client.CreateMantleBackup(
		ctx,
		&proto.CreateMantleBackupRequest{
			MantleBackup: backupSentJson,
		},
	); err != nil {
		return reconcile.Failed("failed to call CreateMantleBackup: %w", err)
	}

	return nil
}

func (r *MantleBackupReconciler) verify(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) *reconcile.Result {
	logger := log.FromContext(ctx)
	logger.Info("starting verification reconciliation")

	var storedPVC corev1.PersistentVolumeClaim
	if err := json.Unmarshal([]byte(backup.Status.PVCManifest), &storedPVC); err != nil {
		return reconcile.Failed("failed to unmarshal PVC manifest: %w", err)
	}

	var storedPV corev1.PersistentVolume
	if err := json.Unmarshal([]byte(backup.Status.PVManifest), &storedPV); err != nil {
		return reconcile.Failed("failed to unmarshal PV manifest: %w", err)
	}

	// create a clone by the snapshot bound to the MB
	if err := createCloneByPV(ctx, r.ceph, &storedPV, backup.Name, MakeVerifyImageName(backup)); err != nil {
		return reconcile.Failed("failed to create a clone by the snapshot: %w", err)
	}

	// create a static PV with the clone
	if result := r.createStaticPVIfNotExists(
		ctx,
		&storedPV,
		MakeVerifyImageName(backup),
		corev1.ResourceList{
			corev1.ResourceStorage: *resource.NewQuantity(*backup.Status.SnapSize, resource.BinarySI),
		},
		MakeVerifyPVName(backup),
		MakeVerifyPVCName(backup),
		labelComponentVerifyVolume,
		true,
	); result.ShouldReturn() {
		return result.WrapIfError("failed to create a static PV with the clone")
	}

	// create a PVC with the PV
	if result := r.createStaticPVCIfNotExists(
		ctx,
		MakeVerifyPVCName(backup),
		MakeVerifyPVName(backup),
		labelComponentVerifyVolume,
		storedPVC.Spec.Resources,
	); result.ShouldReturn() {
		return result.WrapIfError("failed to create a PVC with the PV")
	}

	// create a Job to execute e2fsck on the PVC
	if result := r.createOrUpdateVerifyJob(
		ctx,
		MakeVerifyJobName(backup),
		MakeVerifyPVCName(backup),
	); result.ShouldReturn() {
		return result.WrapIfError("failed to create a Job to execute e2fsck on the PVC")
	}

	// wait for the Job to complete
	jobFinished, jobSucceeded, result := r.checkJobStatus(ctx, MakeVerifyJobName(backup))
	if result.ShouldReturn() {
		return result.WrapIfError("failed to check the Job status")
	}
	if !jobFinished {
		// still running
		return nil
	}

	// update MB's conditions field
	condition := metav1.ConditionTrue
	reason := mantlev1.ConditionReasonVerifiedSuccess
	if !jobSucceeded {
		condition = metav1.ConditionFalse
		reason = mantlev1.ConditionReasonVerifiedFailed
	}
	if result := r.updateMantleBackupCondition(
		ctx, backup,
		mantlev1.BackupConditionVerified,
		condition,
		reason,
	); result.ShouldReturn() {
		return result.WrapIfError("failed to update MantleBackup condition")
	}
	if jobSucceeded {
		logger.Info("succeeded to verify a backup")
	} else {
		logger.Info("the backup did not pass verification", "job", MakeVerifyJobName(backup))
	}

	return nil
}

// checkJobStatus checks the status of the Job with the given name.
// It returns (is job finished, is job succeeded, reconcile.Result).
func (r *MantleBackupReconciler) checkJobStatus(ctx context.Context, jobName string) (bool, bool, *reconcile.Result) {
	var job batchv1.Job
	if err := r.Get(
		ctx,
		types.NamespacedName{
			Namespace: r.managedCephClusterID,
			Name:      jobName,
		},
		&job,
	); err != nil {
		if aerrors.IsNotFound(err) {
			// The cache must be stale.
			return false, false, nil
		}

		return false, false, reconcile.Failed("failed to get Job for checking job status: %w", err)
	}

	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobComplete && c.Status == corev1.ConditionTrue {
			return true, true, nil
		}
		if c.Type == batchv1.JobFailed && c.Status == corev1.ConditionTrue {
			return true, false, nil
		}
	}

	// job is still running
	return false, false, nil
}

func (r *MantleBackupReconciler) provisionRBDSnapshot(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	target *snapshotTarget,
) *reconcile.Result {
	logger := log.FromContext(ctx)

	// Save PVManifest and PVCManifest before creating the RBD snapshot.
	// This guarantees that removeRBDSnapshotFromBackup can locate and remove
	// the snapshot even if the controller crashes after createRBDSnapshot but
	// before the subsequent updateStatus that saves SnapID.
	if err := updateStatus(ctx, r.Client, backup, func() error {
		pvcJs, err := json.Marshal(target.pvc)
		if err != nil {
			logger.Error(err, "failed to marshal PVC")

			return err
		}
		backup.Status.PVCManifest = string(pvcJs)

		pvJs, err := json.Marshal(target.pv)
		if err != nil {
			logger.Error(err, "failed to marshal PV")

			return err
		}
		backup.Status.PVManifest = string(pvJs)

		return nil
	}); err != nil {
		logger.Error(err, "failed to update MantleBackup status", "status", backup.Status)

		return reconcile.Failed("failed to update MantleBackup status: %w", err)
	}

	snapshot, result := r.createRBDSnapshot(ctx, target.poolName, target.imageName, backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to create RBD snapshot")
	}

	alreadyCaptured := false
	if err := updateStatus(ctx, r.Client, backup, func() error {
		alreadyCaptured = backup.IsSnapshotCaptured()
		backup.Status.SnapID = &snapshot.Id
		backup.Status.CreatedAt = metav1.NewTime(snapshot.Timestamp.Time)
		backup.Status.SnapSize = &snapshot.Size

		if backup.Status.TransferPartSize == nil {
			// .status.transferPartSize isn't necessary in the standalone mode,
			// but its value must be set before CreateMantleBackup RPC, so we
			// set it here.
			backup.Status.TransferPartSize = &r.backupTransferPartSize
		}

		meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
			Type: mantlev1.BackupConditionSnapshotCaptured, Status: metav1.ConditionTrue, Reason: mantlev1.ConditionReasonSnapshotCapturedNoProblem})

		return nil
	}); err != nil {
		logger.Error(err, "failed to update MantleBackup status", "status", backup.Status)

		return reconcile.Failed("failed to update MantleBackup status: %w", err)
	}
	logger.Info("succeeded to create a backup")

	// Not observed unconditionally because a reconciliation from a stale cache
	// can run this again for a MantleBackup whose snapshot is already captured.
	// A stale resourceVersion causes the update to fail before reaching this point.
	if !alreadyCaptured {
		duration := time.Since(backup.GetCreationTimestamp().Time).Seconds()
		metrics.BackupSnapshotDurationSeconds.With(prometheus.Labels{
			metrics.LabelPersistentVolumeClaim: backup.Spec.PVC,
			metrics.LabelResourceNamespace:     backup.GetNamespace(),
		}).Observe(duration)
	}

	return nil
}

func (r *MantleBackupReconciler) finalizeStandalone(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) *reconcile.Result {
	logger := log.FromContext(ctx)
	if _, ok := backup.GetAnnotations()[annotDiffTo]; ok {
		return nil
	}

	if !controllerutil.ContainsFinalizer(backup, MantleBackupFinalizerName) {
		return nil
	}

	// We don't wait for the data transfer to finish because there is no reason
	// to keep consuming resources on the data transfer when deletion has been commanded.

	// primaryClean() is called in finalizeStandalone() to delete resources for
	// exported and uploaded snapshots in both standalone and primary Mantle.
	if result := r.primaryCleanup(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to cleanup resources for exported and uploaded snapshots")
	}

	if result := r.removeRBDSnapshotFromBackup(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to remove RBD snapshot from backup")
	}

	_ = metrics.BackupExportedDiffSizeBytes.Delete(prometheus.Labels{
		metrics.LabelPersistentVolumeClaim: backup.Spec.PVC,
		metrics.LabelResourceNamespace:     backup.GetNamespace(),
		metrics.LabelMantleBackup:          backup.GetName(),
	})

	delete(r.exportedDiffSizeCache, backup.GetUID())

	controllerutil.RemoveFinalizer(backup, MantleBackupFinalizerName)
	if err := r.Update(ctx, backup); err != nil {
		logger.Error(err, "failed to remove finalizer", "finalizer", MantleBackupFinalizerName)

		return reconcile.Failed("failed to remove finalizer: %w", err)
	}
	logger.Info("succeeded to delete a backup")

	return nil
}

func (r *MantleBackupReconciler) finalizeSecondary(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) *reconcile.Result {
	logger := log.FromContext(ctx)
	if _, ok := backup.GetAnnotations()[annotDiffTo]; ok {
		return nil
	}

	if !controllerutil.ContainsFinalizer(backup, MantleBackupFinalizerName) {
		return nil
	}

	// We don't wait for the data transfer to finish because there is no reason
	// to keep consuming resources on the data transfer when deletion has been commanded.
	if result := r.secondaryCleanup(ctx, backup, false); result.ShouldReturn() {
		return result.WrapIfError("failed to cleanup resources for exported and uploaded snapshots")
	}

	if result := r.removeRBDSnapshotFromBackup(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to remove RBD snapshot from backup")
	}

	controllerutil.RemoveFinalizer(backup, MantleBackupFinalizerName)
	if err := r.Update(ctx, backup); err != nil {
		logger.Error(err, "failed to remove finalizer", "finalizer", MantleBackupFinalizerName)

		return reconcile.Failed("failed to remove finalizer: %w", err)
	}
	logger.Info("succeeded to delete a backup")

	return nil
}

type dataSyncPrepareResult struct {
	isIncremental                           bool // NOTE: The value is forcibly set to false if isSecondaryMantleBackupSnapshotCaptured is true.
	isSecondaryMantleBackupSnapshotCaptured bool
	diffFrom                                *mantlev1.MantleBackup // non-nil value iff isIncremental is true.
}

func (r *MantleBackupReconciler) prepareForDataSynchronization(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	msc proto.MantleServiceClient,
) (*dataSyncPrepareResult, *reconcile.Result) {
	exportTargetPVCUID, ok := backup.GetLabels()[labelLocalBackupTargetPVCUID]
	if !ok {
		return nil, reconcile.Failed(`"%s" label is missing`, labelLocalBackupTargetPVCUID)
	}
	resp, err := msc.ListMantleBackup(
		ctx,
		&proto.ListMantleBackupRequest{
			PvcUID:    exportTargetPVCUID,
			Namespace: backup.GetNamespace(),
		},
	)
	if err != nil {
		return nil, reconcile.Failed("failed to list MantleBackup in the secondary mantle: %w", err)
	}

	secondaryBackups := make([]mantlev1.MantleBackup, 0)
	if err = json.Unmarshal(resp.GetMantleBackupList(), &secondaryBackups); err != nil {
		return nil, reconcile.Failed("failed to unmarshal the MantleBackup list: %w", err)
	}
	secondaryBackupMap := convertToMap(secondaryBackups)

	secondaryBackup, ok := secondaryBackupMap[backup.GetName()]
	if !ok {
		return nil, reconcile.Failed("secondary MantleBackup not found: %s, %s",
			backup.GetName(), backup.GetNamespace())
	}
	isSecondaryMantleBackupSnapshotCaptured := secondaryBackup.IsSnapshotCaptured()

	if isSecondaryMantleBackupSnapshotCaptured {
		return &dataSyncPrepareResult{
			isIncremental:                           false,
			isSecondaryMantleBackupSnapshotCaptured: true,
			diffFrom:                                nil,
		}, nil
	}

	if syncMode, ok := backup.GetAnnotations()[annotSyncMode]; ok {
		switch syncMode {
		case syncModeFull:
			return &dataSyncPrepareResult{
				isIncremental:                           false,
				isSecondaryMantleBackupSnapshotCaptured: isSecondaryMantleBackupSnapshotCaptured,
				diffFrom:                                nil,
			}, nil
		case syncModeIncremental:
			diffFromName, ok := backup.GetAnnotations()[annotDiffFrom]
			if !ok {
				return nil, reconcile.Failed(`"%s" annotation is missing`, annotDiffFrom)
			}

			var diffFrom mantlev1.MantleBackup
			if err := r.Get(ctx, types.NamespacedName{
				Name:      diffFromName,
				Namespace: backup.GetNamespace(),
			}, &diffFrom); err != nil {
				return nil, reconcile.Failed("failed to get diff-from MantleBackup: %w", err)
			}

			return &dataSyncPrepareResult{
				isIncremental:                           true,
				isSecondaryMantleBackupSnapshotCaptured: isSecondaryMantleBackupSnapshotCaptured,
				diffFrom:                                &diffFrom,
			}, nil
		default:
			return nil, reconcile.Failed("unknown sync mode: %s", syncMode)
		}
	}

	var primaryBackupList mantlev1.MantleBackupList
	// TODO: Perhaps, we may have to use the client without cache.
	if err := r.List(ctx, &primaryBackupList,
		client.InNamespace(backup.GetNamespace()),
		client.MatchingFields{backupPVCUIDIndex: exportTargetPVCUID},
	); err != nil {
		return nil, reconcile.Failed("failed to list primary MantleBackup: %w", err)
	}

	diffFrom := searchForDiffOriginMantleBackup(backup, primaryBackupList.Items, secondaryBackupMap)
	isIncremental := (diffFrom != nil)

	return &dataSyncPrepareResult{
		isIncremental:                           isIncremental,
		isSecondaryMantleBackupSnapshotCaptured: isSecondaryMantleBackupSnapshotCaptured,
		diffFrom:                                diffFrom,
	}, nil
}

func convertToMap(mantleBackups []mantlev1.MantleBackup) map[string]*mantlev1.MantleBackup {
	m := make(map[string]*mantlev1.MantleBackup)
	for _, mantleBackup := range mantleBackups {
		m[mantleBackup.GetName()] = &mantleBackup
	}

	return m
}

func searchForDiffOriginMantleBackup(
	backup *mantlev1.MantleBackup,
	primaryBackups []mantlev1.MantleBackup,
	secondaryBackupMap map[string]*mantlev1.MantleBackup,
) *mantlev1.MantleBackup {
	var diffOrigin *mantlev1.MantleBackup
	for _, primaryBackup := range primaryBackups {
		secondaryBackup, ok := secondaryBackupMap[primaryBackup.Name]
		if !ok {
			continue
		}
		if !primaryBackup.IsSnapshotCaptured() || !secondaryBackup.IsSnapshotCaptured() {
			continue
		}
		if !primaryBackup.DeletionTimestamp.IsZero() || !secondaryBackup.DeletionTimestamp.IsZero() {
			continue
		}
		if *backup.Status.SnapID <= *primaryBackup.Status.SnapID {
			continue
		}
		if diffOrigin == nil || *diffOrigin.Status.SnapID < *primaryBackup.Status.SnapID {
			diffOrigin = &primaryBackup
		}
	}

	return diffOrigin
}

func (r *MantleBackupReconciler) startExportAndUpload(
	ctx context.Context,
	targetBackup *mantlev1.MantleBackup,
	prepareResult *dataSyncPrepareResult,
) *reconcile.Result {
	sourceBackup := prepareResult.diffFrom
	var sourceBackupName *string
	if sourceBackup != nil {
		s := sourceBackup.GetName()
		sourceBackupName = &s
	}

	if result := r.annotateExportTargetMantleBackup(
		ctx, targetBackup, prepareResult.isIncremental, sourceBackupName,
	); result.ShouldReturn() {
		return result.WrapIfError("failed to annotate export target MantleBackup")
	}

	if prepareResult.isIncremental {
		if result := r.annotateExportSourceMantleBackup(ctx, sourceBackup, targetBackup); result.ShouldReturn() {
			return result.WrapIfError("failed to annotate export source MantleBackup")
		}
	}

	if _, err := r.primarySettings.Client.SetSynchronizing(
		ctx,
		&proto.SetSynchronizingRequest{
			Name:      targetBackup.GetName(),
			Namespace: targetBackup.GetNamespace(),
			DiffFrom:  sourceBackupName,
		},
	); err != nil {
		return reconcile.Failed("failed to call SetSynchronizing RPC: %w", err)
	}

	largestCompletedExportPartNum, result := r.startExport(ctx, targetBackup, sourceBackupName)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to export")
	}

	if result := r.startUpload(ctx, targetBackup, largestCompletedExportPartNum); result.ShouldReturn() {
		return result.WrapIfError("failed to upload MantleBackup")
	}

	return reconcile.Requeue()
}

func (r *MantleBackupReconciler) annotateExportTargetMantleBackup(
	ctx context.Context,
	target *mantlev1.MantleBackup,
	incremental bool,
	sourceName *string,
) *reconcile.Result {
	key := client.ObjectKeyFromObject(target)
	if err := r.Get(ctx, key, target); err != nil {
		return reconcile.Failed("failed to get export target MantleBackup: %w", err)
	}

	annot := target.GetAnnotations()
	if annot == nil {
		annot = map[string]string{}
	}
	if incremental {
		annot[annotSyncMode] = syncModeIncremental
		annot[annotDiffFrom] = *sourceName
	} else {
		annot[annotSyncMode] = syncModeFull
	}
	target.SetAnnotations(annot)

	if err := r.Update(ctx, target); err != nil {
		return reconcile.Failed("failed to update export target MantleBackup: %w", err)
	}

	return nil
}

func (r *MantleBackupReconciler) annotateExportSourceMantleBackup(
	ctx context.Context,
	source *mantlev1.MantleBackup,
	target *mantlev1.MantleBackup,
) *reconcile.Result {
	key := client.ObjectKeyFromObject(source)
	if err := r.Get(ctx, key, source); err != nil {
		return reconcile.Failed("failed to get export source MantleBackup: %w", err)
	}

	annot := source.GetAnnotations()
	if annot == nil {
		annot = map[string]string{}
	}
	annot[annotDiffTo] = target.GetName()
	source.SetAnnotations(annot)

	if err := r.Update(ctx, source); err != nil {
		return reconcile.Failed("failed to update export source MantleBackup: %w", err)
	}

	return nil
}

// startExport reconciles export Jobs and PVCs. Note that it might update
// `targetBackup`. Because of this, the values you get from r.Client.Get could
// be outdated due to its stale cache. Therefore, after we call this function,
// we MUST use `targetBackup` directly and MUST NOT use r.Client.Get (nor
// functions like ctrl.CreateOrUpdate which use Get inside) to fetch its values,
// as they might not be current.
func (r *MantleBackupReconciler) startExport(
	ctx context.Context,
	targetBackup *mantlev1.MantleBackup,
	sourceBackupName *string,
) (int, *reconcile.Result) {
	largestCompletedPartNum, result := r.handleCompletedExportJobs(ctx, targetBackup)
	if result.ShouldReturn() {
		return -1, result.WrapIfError("failed to handle completed export jobs")
	}

	if err := r.recordExportedDiffPart(ctx, targetBackup, largestCompletedPartNum); err != nil {
		return -1, reconcile.Failed("failed to record the sizes of the exported part: %w", err)
	}

	if ok, result := r.canNewExportJobBeCreated(ctx); result.ShouldReturn() {
		return -1, result.WrapIfError("failed to check if a new export Job can be created")
	} else if !ok {
		// skip creating an export Job
		return largestCompletedPartNum, nil
	}

	if ok, result := r.haveAllExportJobsCompleted(targetBackup, largestCompletedPartNum); result.ShouldReturn() {
		return -1, result.WrapIfError("failed to check if all export Jobs are completed")
	} else if ok {
		return largestCompletedPartNum, nil
	}

	nextPartNum := largestCompletedPartNum + 1
	if ok, result := r.canNewExportDataPVCBeCreated(ctx, targetBackup, nextPartNum); result.ShouldReturn() {
		return -1, result.WrapIfError("failed to check if a new export data PVC can be created")
	} else if !ok {
		// skip creating an export data PVC and an export Job
		return largestCompletedPartNum, nil
	}

	if result := r.createOrUpdateExportDataPVC(ctx, targetBackup, nextPartNum); result.ShouldReturn() {
		return -1, result.WrapIfError("failed to create or update export data PVC")
	}

	if result := r.createOrUpdateExportJob(ctx, targetBackup, sourceBackupName, largestCompletedPartNum); result.ShouldReturn() {
		return -1, result.WrapIfError("failed to create or update export Job")
	}

	return largestCompletedPartNum, nil
}

// exportContainerName is the name of the container of the export Job, which writes
// the sizes of the exported part to its termination message.
const exportContainerName = "export"

// exportedDiffSizes is the termination message of the export Job. The fields are
// pointers to find missing keys.
type exportedDiffSizes struct {
	UncompressedSize *int64 `json:"uncompressedSize"`
	Size             *int64 `json:"size"`
}

// shouldRecordExportedDiffPart reports whether the part largestCompletedPartNum is the
// next one to record. It is false if the part is already recorded, or if a previous
// part could not be recorded.
func shouldRecordExportedDiffPart(parts []mantlev1.ExportedDiffPart, largestCompletedPartNum int) bool {
	return largestCompletedPartNum == len(parts)
}

// recordExportedDiffPart must run before the next export Job is created: the Pod
// holding the sizes may be deleted after that.
func (r *MantleBackupReconciler) recordExportedDiffPart(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	largestCompletedPartNum int,
) error {
	if !shouldRecordExportedDiffPart(backup.Status.ExportedDiffParts, largestCompletedPartNum) {
		return nil
	}

	jobName := MakeExportJobName(backup, largestCompletedPartNum)
	pods, err := r.listPodsOfJob(ctx, r.Client, jobName)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(pods, func(pod corev1.Pod) bool { return pod.Status.Phase == corev1.PodSucceeded }) {
		// The cache of the Pods may be behind that of the Jobs.
		pods, err = r.listPodsOfJob(ctx, r.primarySettings.APIReader, jobName)
		if err != nil {
			return err
		}
	}
	part, err := getExportedDiffPartFromPods(pods, largestCompletedPartNum)
	if err != nil {
		// A retry can't solve this, and the sizes are only for the metrics, so don't
		// block the backup.
		log.FromContext(ctx).Error(err, "failed to get the sizes of the exported part", "job", jobName)

		return nil
	}

	backup.Status.ExportedDiffParts = append(backup.Status.ExportedDiffParts, part)
	if err := r.Status().Update(ctx, backup); err != nil {
		return fmt.Errorf("failed to update status: %w", err)
	}

	return nil
}

// getExportedDiffPartFromPods reads the sizes of the part partNum from the termination
// message of the succeeded Pod among pods of its export Job.
func getExportedDiffPartFromPods(pods []corev1.Pod, partNum int) (mantlev1.ExportedDiffPart, error) {
	for _, pod := range pods {
		if pod.Status.Phase != corev1.PodSucceeded {
			continue
		}

		var terminated *corev1.ContainerStateTerminated
		for _, status := range pod.Status.ContainerStatuses {
			if status.Name == exportContainerName {
				terminated = status.State.Terminated
			}
		}
		if terminated == nil {
			return mantlev1.ExportedDiffPart{}, fmt.Errorf(
				"no terminated status of the export container in Pod: %s", pod.GetName())
		}
		if terminated.Message == "" {
			return mantlev1.ExportedDiffPart{}, fmt.Errorf("the export container wrote no termination message: %s: "+
				"expected if the Job was created by an older mantle-controller or runs a custom EXPORT_JOB_SCRIPT",
				pod.GetName())
		}

		var sizes exportedDiffSizes
		if err := json.Unmarshal([]byte(terminated.Message), &sizes); err != nil {
			return mantlev1.ExportedDiffPart{}, fmt.Errorf(
				"failed to parse the termination message of Pod: %s: %w", pod.GetName(), err)
		}
		if sizes.UncompressedSize == nil || sizes.Size == nil {
			return mantlev1.ExportedDiffPart{}, fmt.Errorf("the termination message of Pod lacks the sizes: %s: %q",
				pod.GetName(), terminated.Message)
		}

		return mantlev1.ExportedDiffPart{
			PartNum:          partNum,
			UncompressedSize: *sizes.UncompressedSize,
			Size:             *sizes.Size,
		}, nil
	}

	return mantlev1.ExportedDiffPart{}, errors.New("no succeeded Pod")
}

// handleCompletedJobsOfComponent checks completed {export,upload,import} Jobs and
// returns the latest completed part number. It calls hookPerCompletedPart before
// deleting each non-latest Job and also for the latest Job, which is kept.
func (r *MantleBackupReconciler) handleCompletedJobsOfComponent(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	componentLabel string,
	componentPrefix string,
	hookPerCompletedPart *func(partNum int, isLatest bool) error,
) (int, *reconcile.Result) {
	completedJobs, largestPartNum, result := r.listCompletedJobsOfComponent(ctx, backup, componentLabel, componentPrefix)
	if result.ShouldReturn() {
		return -1, result
	}

	for i := range completedJobs {
		job := &completedJobs[i]
		isLatest := job.partNum == largestPartNum

		if hookPerCompletedPart != nil {
			if err := (*hookPerCompletedPart)(job.partNum, isLatest); err != nil {
				return -1, reconcile.Failed("hookPerCompletedPart failed: %w", err)
			}
		}

		// Delete the completed Jobs other than the latest one. The latest
		// completed Job must NOT be deleted because it's used to track the
		// progress of the component.
		if !isLatest {
			if err := r.Delete(ctx, &job.job, &client.DeleteOptions{
				Preconditions: &metav1.Preconditions{
					UID:             &job.job.UID,
					ResourceVersion: &job.job.ResourceVersion,
				},
				PropagationPolicy: new(metav1.DeletePropagationBackground),
			}); err != nil {
				return -1, reconcile.Failed("failed to delete Job: %s: %w", job.job.GetName(), err)
			}
			log.FromContext(ctx).Info("deleted the completed Job", "job", job.job.GetName(), "component", componentLabel)
		}
	}

	return largestPartNum, nil
}

type completedComponentJob struct {
	job     batchv1.Job
	partNum int
}

// listCompletedJobsOfComponent lists the completed Jobs of the given component that
// belong to the backup, and returns them together with the largest part number among
// them (-1 if there is none).
func (r *MantleBackupReconciler) listCompletedJobsOfComponent(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	componentLabel string,
	componentPrefix string,
) ([]completedComponentJob, int, *reconcile.Result) {
	var jobList batchv1.JobList
	if err := r.List(ctx, &jobList, &client.ListOptions{
		Namespace: r.managedCephClusterID,
		LabelSelector: labels.SelectorFromSet(map[string]string{
			labelAppNameKey:   labelAppNameValue,
			labelComponentKey: componentLabel,
		}),
	}); err != nil {
		return nil, -1, reconcile.Failed("failed to list Jobs: %w", err)
	}

	var completedJobs []completedComponentJob
	largestPartNum := -1
	for _, job := range jobList.Items {
		if !IsJobConditionTrue(job.Status.Conditions, batchv1.JobComplete) {
			continue
		}

		partNum, ok := ExtractPartNumFromComponentJobName(componentPrefix, job.GetName(), backup)
		if !ok {
			continue
		}

		completedJobs = append(completedJobs, completedComponentJob{job: job, partNum: partNum})
		largestPartNum = max(largestPartNum, partNum)
	}

	return completedJobs, largestPartNum, nil
}

func (r *MantleBackupReconciler) handleCompletedExportJobs(ctx context.Context, backup *mantlev1.MantleBackup) (int, *reconcile.Result) {
	return r.handleCompletedJobsOfComponent(ctx, backup, labelComponentExportJob, MantleExportJobPrefix, nil)
}

func (r *MantleBackupReconciler) canNewJobBeCreated(ctx context.Context, maxJobs int, component string) (bool, *reconcile.Result) {
	if maxJobs == 0 {
		return true, nil
	}

	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs, &client.ListOptions{
		Namespace: r.managedCephClusterID,
		LabelSelector: labels.SelectorFromSet(map[string]string{
			labelAppNameKey:   labelAppNameValue,
			labelComponentKey: component,
		}),
	}); err != nil {
		return false, reconcile.Failed("failed to list %s Jobs: %w", component, err)
	}

	// exclude completed jobs
	count := 0
	for _, job := range jobs.Items {
		if !IsJobConditionTrue(job.Status.Conditions, batchv1.JobComplete) {
			count++
		}
	}

	return count < maxJobs, nil
}

func (r *MantleBackupReconciler) canNewExportJobBeCreated(ctx context.Context) (bool, *reconcile.Result) {
	return r.canNewJobBeCreated(ctx, r.primarySettings.MaxExportJobs, labelComponentExportJob)
}

func (r *MantleBackupReconciler) canNewExportDataPVCBeCreated(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	partNum int,
) (bool, *reconcile.Result) {
	if r.primarySettings.MaxExportDataPVCs == 0 {
		return true, nil
	}

	// If the PVC for this part already exists, allow reconciliation to continue
	// even when the PVC limit is reached so that the corresponding Job can be
	// created or updated.
	pvcName := MakeExportDataPVCName(backup, partNum)
	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, types.NamespacedName{
		Name:      pvcName,
		Namespace: r.managedCephClusterID,
	}, &pvc); err != nil {
		if !aerrors.IsNotFound(err) {
			return false, reconcile.Failed("failed to get export data PVC: %s/%s: %w",
				r.managedCephClusterID, pvcName, err)
		}
	} else {
		return true, nil
	}

	pvcs, err := r.listExportDataPVCs(ctx)
	if err != nil {
		return false, reconcile.Failed("failed to count the existing export data PVCs: %w", err)
	}

	// Count terminating PVCs because their backing PVs can still consume disk space.
	return len(pvcs) < r.primarySettings.MaxExportDataPVCs, nil
}

// listExportDataPVCs lists all of the export data PVCs, including terminating ones.
func (r *MantleBackupReconciler) listExportDataPVCs(
	ctx context.Context,
) ([]corev1.PersistentVolumeClaim, error) {
	var pvcs corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &pvcs, &client.ListOptions{
		Namespace: r.managedCephClusterID,
		LabelSelector: labels.SelectorFromSet(map[string]string{
			labelAppNameKey:   labelAppNameValue,
			labelComponentKey: labelComponentExportData,
		}),
	}); err != nil {
		return nil, fmt.Errorf("failed to list export data PVCs: %w", err)
	}

	return pvcs.Items, nil
}

// doesMantleBackupHoldExportDataPVC reports whether backup currently has any export
// data PVC. Such a backup must not be blocked by a higher priority one, because its
// export data PVCs occupy the PVC slots limited by MaxExportDataPVCs and are only
// released by the reconciliation of the backup itself. Blocking it would keep the
// slots occupied forever and deadlock every backup, including the higher priority
// ones waiting for a free slot.
//
// Terminating PVCs count as held, just as they do in canNewExportDataPVCBeCreated,
// because they still occupy a slot until they are actually gone.
func (r *MantleBackupReconciler) doesMantleBackupHoldExportDataPVC(
	ctx context.Context, backup *mantlev1.MantleBackup,
) (bool, error) {
	pvcs, err := r.listExportDataPVCs(ctx)
	if err != nil {
		return false, err
	}

	prefix := fmt.Sprintf("%s%s-", MantleExportDataPVCPrefix, string(backup.GetUID()))
	for _, pvc := range pvcs {
		if strings.HasPrefix(pvc.GetName(), prefix) {
			return true, nil
		}
	}

	return false, nil
}

func (r *MantleBackupReconciler) canNewImportJobBeCreated(ctx context.Context) (bool, *reconcile.Result) {
	if r.secondarySettings == nil {
		return true, nil
	}

	return r.canNewJobBeCreated(ctx, r.secondarySettings.MaxImportJobs, labelComponentImportJob)
}

func (r *MantleBackupReconciler) getPartNumRangeOfExpectedRunningUploadJobs(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	exportedPartNum,
	uploadedPartNum int,
) (int, int, *reconcile.Result) {
	if r.primarySettings.MaxUploadJobs == 0 {
		return uploadedPartNum + 1, exportedPartNum, nil
	}

	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs, &client.ListOptions{
		Namespace: r.managedCephClusterID,
		LabelSelector: labels.SelectorFromSet(map[string]string{
			labelAppNameKey:   labelAppNameValue,
			labelComponentKey: labelComponentUploadJob,
		}),
	}); err != nil {
		return 0, 0, reconcile.Failed("failed to list upload Jobs: %w", err)
	}

	// Count not completed upload Jobs that are NOT related to the backup.
	count := 0
	for _, job := range jobs.Items {
		if IsJobConditionTrue(job.Status.Conditions, batchv1.JobComplete) {
			continue
		}
		_, ok := ExtractPartNumFromUploadJobName(job.GetName(), backup)
		if ok {
			continue
		}
		count++
	}

	throttle := max(0, r.primarySettings.MaxUploadJobs-count)

	return uploadedPartNum + 1, min(exportedPartNum, uploadedPartNum+throttle), nil
}

func (r *MantleBackupReconciler) getPoolAndImageFromStatusPVManifest(backup *mantlev1.MantleBackup) (string, string, *reconcile.Result) {
	var pv corev1.PersistentVolume
	if err := json.Unmarshal([]byte(backup.Status.PVManifest), &pv); err != nil {
		return "", "", reconcile.Failed("failed to unmarshal status.PVManifest: %w", err)
	}

	return pv.Spec.CSI.VolumeAttributes["pool"], pv.Spec.CSI.VolumeAttributes["imageName"], nil
}

func (r *MantleBackupReconciler) getNumberOfParts(backup *mantlev1.MantleBackup) (int, *reconcile.Result) {
	numParts, err := calcNumberOfParts(backup)
	if err != nil {
		return 0, reconcile.Failed("%w", err)
	}

	return numParts, nil
}

func calcNumberOfParts(backup *mantlev1.MantleBackup) (int, error) {
	if backup.Status.SnapSize == nil {
		return 0, fmt.Errorf("failed to get status.snapSize: %s/%s", backup.GetNamespace(), backup.GetName())
	}
	if backup.Status.TransferPartSize == nil {
		return 0, fmt.Errorf("failed to get status.transferPartSize: %s/%s", backup.GetNamespace(), backup.GetName())
	}

	transferPartSize, ok := backup.Status.TransferPartSize.AsInt64()
	if !ok {
		return 0, fmt.Errorf("failed to convert transferPartSize to int64: %s/%s: %s",
			backup.GetNamespace(), backup.GetName(), backup.Status.TransferPartSize.String())
	}
	if transferPartSize <= 0 {
		return 0, fmt.Errorf("transferPartSize is not positive: %s/%s: %s",
			backup.GetNamespace(), backup.GetName(), backup.Status.TransferPartSize.String())
	}

	numParts := *backup.Status.SnapSize / transferPartSize
	if *backup.Status.SnapSize%transferPartSize != 0 {
		numParts++
	}

	return int(numParts), nil
}

func (r *MantleBackupReconciler) haveAllExportJobsCompleted(backup *mantlev1.MantleBackup, largestCompletedPartNum int) (bool, *reconcile.Result) {
	limit, result := r.getNumberOfParts(backup)
	if result.ShouldReturn() {
		return false, result.WrapIfError("failed to get the number of the parts of the exported data")
	}

	return largestCompletedPartNum+1 == limit, nil
}

func (r *MantleBackupReconciler) startUpload(ctx context.Context, targetBackup *mantlev1.MantleBackup, largestCompletedExportPartNum int) *reconcile.Result {
	largestCompletedUploadPartNum, result := r.handleCompletedUploadJobs(ctx, targetBackup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to handle completed upload jobs")
	}

	if err := r.setExportedDiffSizeMetric(ctx, targetBackup, largestCompletedUploadPartNum); err != nil {
		log.FromContext(ctx).Error(err, "failed to set exported diff size metric")
	}

	if result := r.createOrUpdateUploadJobs(
		ctx,
		targetBackup,
		largestCompletedExportPartNum,
		largestCompletedUploadPartNum,
	); result.ShouldReturn() {
		return result.WrapIfError("failed to create or update upload jobs")
	}

	return nil
}

// setExportedDiffSizeMetric HeadObjects the uploaded diff parts up through
// largestCompletedUploadPartNum, sums their sizes, and overwrites (Set) the
// backup_exported_diff_size_bytes gauge with that total. Parts already summed in a
// previous call for this backup (tracked in exportedDiffSizeCache) are not re-fetched;
// only the newly completed parts are HeadObject'ed and added to the cached total. If
// exportedDiffSizeCache has no entry for this backup, all the parts are HeadObject'ed
// once to rebuild it.
func (r *MantleBackupReconciler) setExportedDiffSizeMetric(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	largestCompletedUploadPartNum int,
) error {
	if largestCompletedUploadPartNum < 0 {
		return nil
	}

	if result := r.prepareObjectStorageClient(ctx); result.ShouldReturn() {
		_, err := result.ToCtrlResult()

		return fmt.Errorf("failed to prepare object storage client: %w", err)
	}

	cached, ok := r.exportedDiffSizeCache[backup.GetUID()]

	firstPartNum := 0
	var totalSize int64
	if ok && cached.largestPartNum <= largestCompletedUploadPartNum {
		firstPartNum = cached.largestPartNum + 1
		totalSize = cached.totalSize
	}

	for partNum := firstPartNum; partNum <= largestCompletedUploadPartNum; partNum++ {
		key := MakeObjectNameOfExportedData(backup.GetName(), string(backup.GetUID()), partNum, backup.Spec.TransferCompression)
		size, err := r.objectStorageClient.GetSize(ctx, key)
		if err != nil {
			return fmt.Errorf("failed to get size of exported data part %d: %w", partNum, err)
		}
		totalSize += size
	}

	r.exportedDiffSizeCache[backup.GetUID()] = exportedDiffSizeCacheEntry{
		largestPartNum: largestCompletedUploadPartNum,
		totalSize:      totalSize,
	}

	metrics.BackupExportedDiffSizeBytes.With(prometheus.Labels{
		metrics.LabelPersistentVolumeClaim: backup.Spec.PVC,
		metrics.LabelResourceNamespace:     backup.GetNamespace(),
		metrics.LabelMantleBackup:          backup.GetName(),
	}).Set(float64(totalSize))

	return nil
}

func (r *MantleBackupReconciler) getLargestCompletedUploadPartNum(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) (int, error) {
	_, largestPartNum, result := r.listCompletedJobsOfComponent(ctx, backup, labelComponentUploadJob, MantleUploadJobPrefix)
	if result.ShouldReturn() {
		_, err := result.ToCtrlResult()

		return -1, err
	}

	return largestPartNum, nil
}

func (r *MantleBackupReconciler) handleCompletedUploadJobs(ctx context.Context, backup *mantlev1.MantleBackup) (int, *reconcile.Result) {
	cleanUpPartResources := func(partNum int, isLatest bool) error {
		// Delete the export data PVC of every completed part, including the
		// latest one. Its data has already been uploaded, so it's no longer
		// needed. If we kept the PVC of the latest completed part until its
		// upload Job is deleted, the backup could deadlock when the number of
		// the export data PVCs reaches MaxExportDataPVCs: the PVC couldn't be
		// deleted until the upload Job of the next part completes, and the
		// next part couldn't make progress without a free PVC slot.
		//
		// For example, suppose that MaxExportDataPVCs is 2, two multi-part
		// backups A and B are in progress, and we kept the PVC of the latest
		// completed part of each backup:
		//
		//              | part 0                   | part 1
		//     ---------+--------------------------+----------------------
		//     backup A | uploaded (PVC A-0 kept)  | can't create PVC A-1
		//     backup B | uploaded (PVC B-0 kept)  | can't create PVC B-1
		//
		//     existing PVCs: A-0, B-0 (= MaxExportDataPVCs, no free slot)
		//
		// In this situation, A would be stuck by the following circular wait,
		// where "X <- Y" means X waits for Y (the same applies to B):
		//
		//     PVC A-0 is deleted
		//       <- upload Job A-0 is deleted (it's kept while it's the
		//          latest completed upload Job of A)
		//       <- upload Job A-1 completes
		//       <- export Job A-1 completes
		//       <- PVC A-1 is created
		//       <- a PVC slot gets free
		//       <- PVC A-0 or PVC B-0 is deleted (back to the beginning)
		if err := r.deleteExportDataPVC(ctx, backup, partNum); err != nil {
			return err
		}

		// Delete the Pods of the export and upload Jobs of the part. The
		// pvc-protection controller does not remove the export data PVC deleted
		// above until all Pods referring to it are deleted, not just terminated.
		// Keeping those Pods would leave the PVC terminating and occupying a PVC
		// slot, which could deadlock the backup when the number of export data
		// PVCs reaches MaxExportDataPVCs. Deleting a non-latest upload Job also
		// deletes its Pods, but the latest upload Job is kept for progress
		// tracking, so explicitly delete the Pods of both Jobs for the latest
		// part.
		if !isLatest {
			return nil
		}

		for _, jobName := range []string{
			MakeExportJobName(backup, partNum),
			MakeUploadJobName(backup, partNum),
		} {
			if err := r.deletePodsOfJob(ctx, jobName); err != nil {
				return fmt.Errorf("failed to delete the Pods of the Job of the completed part: %s: %w", jobName, err)
			}
		}

		return nil
	}

	return r.handleCompletedJobsOfComponent(
		ctx,
		backup,
		labelComponentUploadJob,
		MantleUploadJobPrefix,
		&cleanUpPartResources,
	)
}

func (r *MantleBackupReconciler) deleteExportDataPVC(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	partNum int,
) error {
	key := types.NamespacedName{
		Name:      MakeExportDataPVCName(backup, partNum),
		Namespace: r.managedCephClusterID,
	}
	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, key, &pvc); err != nil {
		if aerrors.IsNotFound(err) {
			return nil
		}

		return fmt.Errorf("failed to get export data PVC: %s: %w", key, err)
	}
	if !pvc.GetDeletionTimestamp().IsZero() {
		return nil
	}

	if err := r.Delete(ctx, &pvc, &client.DeleteOptions{
		Preconditions: &metav1.Preconditions{
			UID:             &pvc.UID,
			ResourceVersion: &pvc.ResourceVersion,
		},
	}); err != nil && !aerrors.IsNotFound(err) {
		return fmt.Errorf("failed to delete export data PVC: %s: %w", key, err)
	}

	return nil
}

func (r *MantleBackupReconciler) listPodsOfJob(
	ctx context.Context,
	reader client.Reader,
	jobName string,
) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := reader.List(ctx, &pods,
		client.InNamespace(r.managedCephClusterID),
		client.MatchingLabels{batchv1.JobNameLabel: jobName},
	); err != nil {
		return nil, fmt.Errorf("failed to list Pods of Job: %s: %w", jobName, err)
	}

	return pods.Items, nil
}

func (r *MantleBackupReconciler) deletePodsOfJob(ctx context.Context, jobName string) error {
	// List the Pods first to avoid sending an unnecessary DeleteAllOf write
	// request to kube-apiserver when there are no Pods to delete.
	pods, err := r.listPodsOfJob(ctx, r.Client, jobName)
	if err != nil {
		return err
	}
	if len(pods) == 0 {
		return nil
	}

	if err := r.DeleteAllOf(
		ctx,
		&corev1.Pod{},
		client.InNamespace(r.managedCephClusterID),
		client.MatchingLabels{batchv1.JobNameLabel: jobName},
	); err != nil {
		return fmt.Errorf("failed to delete Pods of Job: %s: %w", jobName, err)
	}

	return nil
}

func calculateExportDataPVCSize(
	transferPartSize *resource.Quantity,
	multiplier float64,
) (*resource.Quantity, error) {
	if transferPartSize == nil {
		return nil, errors.New("transferPartSize cannot be nil")
	}

	pvcSizeI64, ok := transferPartSize.AsInt64()
	if !ok {
		return nil, fmt.Errorf("failed to convert status.transferPartSize to int64: %s", transferPartSize.String())
	}

	const mib = 1024 * 1024
	pvcSizeI64 = int64(float64(pvcSizeI64)*multiplier/float64(mib)) * mib
	// The margin of the PVC size accounts for the filesystem metadata overhead required in addition
	// to the backup data itself. The lower bound prevents the metadata from taking up a disproportionately
	// large share of the PVC when the backup data size is small.
	pvcSizeI64 = max(pvcSizeI64, int64(1024*mib))

	pvcSize := resource.NewQuantity(pvcSizeI64, transferPartSize.Format)
	if pvcSize == nil {
		return nil, fmt.Errorf("resource.NewQuantity failed: %d %s", pvcSizeI64, string(transferPartSize.Format))
	}

	return pvcSize, nil
}

func (r *MantleBackupReconciler) createOrUpdateExportDataPVC(
	ctx context.Context,
	target *mantlev1.MantleBackup,
	partNum int,
) *reconcile.Result {
	var targetPVC corev1.PersistentVolumeClaim
	if err := json.Unmarshal([]byte(target.Status.PVCManifest), &targetPVC); err != nil {
		return reconcile.Failed("failed to unmarshal the PVC manifest: %w", err)
	}

	pvcSize, err := calculateExportDataPVCSize(
		target.Status.TransferPartSize, r.primarySettings.ExportDataPVCSizeMultiplier,
	)
	if err != nil {
		return reconcile.Failed("failed to calculate export data PVC size: %s/%s: %w",
			target.GetNamespace(), target.GetName(), err)
	}

	var pvc corev1.PersistentVolumeClaim
	pvc.SetName(MakeExportDataPVCName(target, partNum))
	pvc.SetNamespace(r.managedCephClusterID)
	if _, err = ctrl.CreateOrUpdate(ctx, r.Client, &pvc, func() error {
		labels := pvc.GetLabels()
		if labels == nil {
			labels = make(map[string]string)
		}
		labels[labelAppNameKey] = labelAppNameValue
		labels[labelComponentKey] = labelComponentExportData
		pvc.SetLabels(labels)

		if len(r.primarySettings.ExportDataPVCAnnotations) > 0 {
			annotations := pvc.GetAnnotations()
			if annotations == nil {
				annotations = make(map[string]string, len(r.primarySettings.ExportDataPVCAnnotations))
			}
			maps.Copy(annotations, r.primarySettings.ExportDataPVCAnnotations)
			pvc.SetAnnotations(annotations)
		}

		if pvc.Spec.Resources.Requests == nil {
			pvc.Spec.Resources.Requests = map[corev1.ResourceName]resource.Quantity{}
		}
		currentSize, exists := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		if !exists || pvcSize.Cmp(currentSize) >= 0 {
			pvc.Spec.Resources.Requests[corev1.ResourceStorage] = *pvcSize
		}

		if !pvc.CreationTimestamp.IsZero() {
			return nil
		}
		pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
		pvc.Spec.StorageClassName = &r.primarySettings.ExportDataStorageClass

		return nil
	}); err != nil {
		return reconcile.Failed("failed to create or update export data PVC: %w", err)
	}

	return nil
}

func MakeExportJobName(target *mantlev1.MantleBackup, index int) string {
	return fmt.Sprintf("%s%s-%d", MantleExportJobPrefix, string(target.GetUID()), index)
}

func MakeUploadJobName(target *mantlev1.MantleBackup, index int) string {
	return fmt.Sprintf("%s%s-%d", MantleUploadJobPrefix, string(target.GetUID()), index)
}

func MakeExportDataPVCName(target *mantlev1.MantleBackup, index int) string {
	return fmt.Sprintf("%s%s-%d", MantleExportDataPVCPrefix, string(target.GetUID()), index)
}

func MakeObjectNameOfExportedData(name, uid string, index int, transferCompression string) string {
	extension := ".bin"
	if transferCompression == transferCompressionZstd {
		extension += ".zst"
	}

	return fmt.Sprintf("%s-%s-%d%s", name, uid, index, extension)
}

func MakeImportJobName(target *mantlev1.MantleBackup, index int) string {
	return fmt.Sprintf("%s%s-%d", MantleImportJobPrefix, string(target.GetUID()), index)
}

func MakeMiddleSnapshotName(backup *mantlev1.MantleBackup, offset int) string {
	return fmt.Sprintf("%s-offset-%d", backup.GetAnnotations()[domain.AnnotRemoteUID], offset)
}

func MakeVerifyImageName(target *mantlev1.MantleBackup) string {
	return mantleVerifyImagePrefix + string(target.GetUID())
}

func MakeVerifyJobName(target *mantlev1.MantleBackup) string {
	return MantleVerifyJobPrefix + string(target.GetUID())
}

func MakeVerifyPVCName(target *mantlev1.MantleBackup) string {
	return mantleVerifyPVCPrefix + string(target.GetUID())
}

func MakeVerifyPVName(target *mantlev1.MantleBackup) string {
	return mantleVerifyPVPrefix + string(target.GetUID())
}

func MakeZeroOutJobName(target *mantlev1.MantleBackup) string {
	return MantleZeroOutJobPrefix + string(target.GetUID())
}

func MakeZeroOutPVCName(target *mantlev1.MantleBackup) string {
	return MantleZeroOutPVCPrefix + string(target.GetUID())
}

func MakeZeroOutPVName(target *mantlev1.MantleBackup) string {
	return MantleZeroOutPVPrefix + string(target.GetUID())
}

func ExtractPartNumFromComponentJobName(componentPrefix string, jobName string, backup *mantlev1.MantleBackup) (int, bool) {
	prefix := fmt.Sprintf("%s%s-", componentPrefix, string(backup.GetUID()))
	partNumString, ok := strings.CutPrefix(jobName, prefix)
	if !ok {
		return 0, false
	}
	partNum, err := strconv.Atoi(partNumString)
	if err != nil {
		return 0, false
	}

	return partNum, true
}

func ExtractPartNumFromExportJobName(jobName string, backup *mantlev1.MantleBackup) (int, bool) {
	return ExtractPartNumFromComponentJobName(MantleExportJobPrefix, jobName, backup)
}

func ExtractPartNumFromUploadJobName(jobName string, backup *mantlev1.MantleBackup) (int, bool) {
	return ExtractPartNumFromComponentJobName(MantleUploadJobPrefix, jobName, backup)
}

func ExtractPartNumFromImportJobName(jobName string, backup *mantlev1.MantleBackup) (int, bool) {
	return ExtractPartNumFromComponentJobName(MantleImportJobPrefix, jobName, backup)
}

// setJobPodLabels sets r.jobPodLabels to the Pod template of job. The Pod
// template of a Job is immutable, so call this only when the Job is created.
func (r *MantleBackupReconciler) setJobPodLabels(job *batchv1.Job) {
	if len(r.jobPodLabels) == 0 {
		return
	}

	job.Spec.Template.Labels = maps.Clone(r.jobPodLabels)
}

func (r *MantleBackupReconciler) createOrUpdateExportJob(
	ctx context.Context,
	target *mantlev1.MantleBackup,
	sourceBackupNamePtr *string,
	largestCompletedPartNum int,
) *reconcile.Result {
	sourceBackupName := ""
	if sourceBackupNamePtr != nil {
		sourceBackupName = *sourceBackupNamePtr
	}

	poolName, imageName, result := r.getPoolAndImageFromStatusPVManifest(target)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get pool and image from .status.PVManifest")
	}

	partNum := largestCompletedPartNum + 1

	transferPartSize, ok := target.Status.TransferPartSize.AsInt64()
	if !ok {
		return reconcile.Failed("failed to convert transferPartSize to int64: %d", transferPartSize)
	}

	script := os.Getenv(EnvExportJobScript)
	if script == "" {
		script = EmbedJobExportScript
	}

	var job batchv1.Job
	job.SetName(MakeExportJobName(target, partNum))
	job.SetNamespace(r.managedCephClusterID)
	if _, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
		labels := job.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelAppNameKey] = labelAppNameValue
		labels[labelComponentKey] = labelComponentExportJob
		job.SetLabels(labels)

		job.Spec.BackoffLimit = new(int32(65535))

		// create replacement Pods only when the terminating Pod is fully terminal
		// because the Pods of an export Job share the temporary files on the export-data PVC.
		job.Spec.PodReplacementPolicy = new(batchv1.Failed)

		if !job.CreationTimestamp.IsZero() {
			return nil
		}
		r.setJobPodLabels(&job)

		job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
			FSGroup:      new(nonRootFSGroup),
			RunAsGroup:   new(nonRootGroupID),
			RunAsNonRoot: new(true),
			RunAsUser:    new(nonRootUserID),
		}

		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyOnFailure

		if r.primarySettings != nil {
			job.Spec.Template.Spec.Affinity = r.primarySettings.ExportJobAffinity
		}

		job.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:    exportContainerName,
				Command: []string{bashPath, "-c", script},
				Env: []corev1.EnvVar{
					{
						Name: "ROOK_CEPH_USERNAME",
						ValueFrom: &corev1.EnvVarSource{
							SecretKeyRef: &corev1.SecretKeySelector{
								Key: "ceph-username",
								LocalObjectReference: corev1.LocalObjectReference{
									Name: rookCephMonName,
								},
							},
						},
					},
					{
						Name:  "POOL_NAME",
						Value: poolName,
					},
					{
						Name:  "SRC_IMAGE_NAME",
						Value: imageName,
					},
					{
						Name:  "FROM_SNAP_NAME",
						Value: sourceBackupName,
					},
					{
						Name:  "SRC_SNAP_NAME",
						Value: target.GetName(),
					},
					{
						Name:  envPartNum,
						Value: strconv.Itoa(partNum),
					},
					{
						Name:  envTransferCompression,
						Value: target.Spec.TransferCompression,
					},
					{
						Name:  "TRANSFER_PART_SIZE_IN_BYTES",
						Value: strconv.FormatInt(transferPartSize, 10),
					},
					{
						Name:  "EXPORT_TARGET_MANTLE_BACKUP_UID",
						Value: string(target.GetUID()),
					},
				},
				Image:           r.podImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				VolumeMounts: []corev1.VolumeMount{
					{
						MountPath: "/etc/ceph",
						Name:      volumeCephConfig,
					},
					{
						MountPath: "/etc/rook",
						Name:      volumeMonEndpoint,
					},
					{
						MountPath: "/var/lib/rook-ceph-mon",
						Name:      volumeCephAdminSecret,
						ReadOnly:  true,
					},
					{
						MountPath: "/mantle",
						Name:      volumeToStore,
					},
				},
			},
		}

		job.Spec.Template.Spec.Volumes = []corev1.Volume{
			{
				Name: volumeToStore,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: MakeExportDataPVCName(target, partNum),
					},
				},
			},
			{
				Name: volumeCephAdminSecret,
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName: rookCephMonName,
						Optional:   new(false),
						Items: []corev1.KeyToPath{{
							Key:  "ceph-secret",
							Path: "secret.keyring",
						}},
					},
				},
			},
			{
				Name: volumeMonEndpoint,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						Items: []corev1.KeyToPath{
							{
								Key:  "data",
								Path: "mon-endpoints",
							},
						},
						LocalObjectReference: corev1.LocalObjectReference{
							Name: "rook-ceph-mon-endpoints",
						},
					},
				},
			},
			{
				Name: volumeCephConfig,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			},
		}

		return nil
	}); err != nil {
		return reconcile.Failed("failed to create or update export Job: %w", err)
	}

	return nil
}

func (r *MantleBackupReconciler) createOrUpdateUploadJobs(
	ctx context.Context,
	target *mantlev1.MantleBackup,
	largestCompletedExportPartNum,
	largestCompletedUploadPartNum int,
) *reconcile.Result {
	minPartNum, maxPartNum, result := r.getPartNumRangeOfExpectedRunningUploadJobs(
		ctx,
		target,
		largestCompletedExportPartNum,
		largestCompletedUploadPartNum,
	)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get part num range of runnable upload jobs")
	}

	script := os.Getenv(EnvUploadJobScript)
	if script == "" {
		script = EmbedJobUploadScript
	}

	for partNum := minPartNum; partNum <= maxPartNum; partNum++ {
		var job batchv1.Job
		job.SetName(MakeUploadJobName(target, partNum))
		job.SetNamespace(r.managedCephClusterID)
		if _, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
			labels := job.GetLabels()
			if labels == nil {
				labels = map[string]string{}
			}
			labels[labelAppNameKey] = labelAppNameValue
			labels[labelComponentKey] = labelComponentUploadJob
			job.SetLabels(labels)

			job.Spec.BackoffLimit = new(int32(65535))

			if !job.CreationTimestamp.IsZero() {
				return nil
			}
			r.setJobPodLabels(&job)

			job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
				FSGroup:      new(nonRootFSGroup),
				RunAsGroup:   new(nonRootGroupID),
				RunAsNonRoot: new(true),
				RunAsUser:    new(nonRootUserID),
			}

			job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyOnFailure

			if r.primarySettings != nil {
				job.Spec.Template.Spec.Affinity = r.primarySettings.UploadJobAffinity
			}

			job.Spec.Template.Spec.Containers = []corev1.Container{
				{
					Name:    "upload",
					Command: []string{bashPath, "-c", script},
					Env: []corev1.EnvVar{
						{
							Name:  "OBJ_NAME",
							Value: MakeObjectNameOfExportedData(target.GetName(), string(target.GetUID()), partNum, target.Spec.TransferCompression),
						},
						{
							Name:  "BUCKET_NAME",
							Value: r.objectStorageSettings.BucketName,
						},
						{
							Name:  "OBJECT_STORAGE_ENDPOINT",
							Value: r.objectStorageSettings.Endpoint,
						},
						{
							Name: envAWSAccessKeyID,
							ValueFrom: &corev1.EnvVarSource{
								SecretKeyRef: &corev1.SecretKeySelector{
									LocalObjectReference: corev1.LocalObjectReference{
										Name: r.envSecret,
									},
									Key: envAWSAccessKeyID,
								},
							},
						},
						{
							Name: envAWSSecretAccessKey,
							ValueFrom: &corev1.EnvVarSource{
								SecretKeyRef: &corev1.SecretKeySelector{
									LocalObjectReference: corev1.LocalObjectReference{
										Name: r.envSecret,
									},
									Key: envAWSSecretAccessKey,
								},
							},
						},
						{
							Name:  "HTTP_PROXY",
							Value: r.proxySettings.HttpProxy,
						},
						{
							Name:  "HTTPS_PROXY",
							Value: r.proxySettings.HttpsProxy,
						},
						{
							Name:  "NO_PROXY",
							Value: r.proxySettings.NoProxy,
						},
						{
							Name:  envPartNum,
							Value: strconv.Itoa(partNum),
						},
						{
							Name:  envTransferCompression,
							Value: target.Spec.TransferCompression,
						},
					},
					Image:           r.podImage,
					ImagePullPolicy: corev1.PullIfNotPresent,
					VolumeMounts: []corev1.VolumeMount{
						{
							MountPath: "/mantle",
							Name:      volumeToStore,
						},
					},
				},
			}

			job.Spec.Template.Spec.Volumes = []corev1.Volume{
				{
					Name: volumeToStore,
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: MakeExportDataPVCName(target, partNum),
						},
					},
				},
			}

			if r.objectStorageSettings.CACertConfigMap != nil {
				container := job.Spec.Template.Spec.Containers[0]
				container.Env = append(
					container.Env,
					corev1.EnvVar{
						Name:  "CERT_FILE",
						Value: "/mantle_ca_cert/" + *r.objectStorageSettings.CACertKey,
					},
				)
				container.VolumeMounts = append(
					container.VolumeMounts,
					corev1.VolumeMount{
						MountPath: "/mantle_ca_cert",
						Name:      volumeCACert,
					},
				)
				job.Spec.Template.Spec.Volumes = append(job.Spec.Template.Spec.Volumes,
					corev1.Volume{
						Name: volumeCACert,
						VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{
									Name: *r.objectStorageSettings.CACertConfigMap,
								},
							},
						},
					},
				)
			}

			return nil
		}); err != nil {
			return reconcile.Failed("failed to create or update upload Job: %w", err)
		}
	}

	return nil
}

func (r *MantleBackupReconciler) startImport(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	target *snapshotTarget,
) *reconcile.Result {
	logger := log.FromContext(ctx).WithValues("pool", target.poolName, "image", target.imageName)
	ctx = log.IntoContext(ctx, logger)
	logger.Info("starting import reconciliation",
		"pv", target.pv.GetName(),
		"pvc", fmt.Sprintf("%s/%s", target.pvc.GetNamespace(), target.pvc.GetName()),
		"syncMode", backup.GetAnnotations()[annotSyncMode],
		"diffFrom", backup.GetAnnotations()[annotDiffFrom],
		"remoteUID", backup.GetAnnotations()[domain.AnnotRemoteUID],
	)

	if !r.doesMantleBackupHaveSyncModeAnnot(backup) {
		// SetSynchronizing is not called yet or the cache is stale.
		// Note that we should not return a successful reconcile.Result here because we can't proceed to secondaryCleanup.
		logger.Info("waiting for the primary mantle-controller to start synchronization", "annotation", annotSyncMode)

		return reconcile.Requeue()
	}

	if uploaded, result := r.isExportDataAlreadyUploaded(ctx, backup, 0); result.ShouldReturn() {
		return result.WrapIfError("failed to check if export data part 0 is already uploaded")
	} else if !uploaded {
		logger.Info("waiting for the export data to be uploaded", "partNum", 0,
			"objectName", MakeObjectNameOfExportedData(backup.GetName(), backup.GetAnnotations()[domain.AnnotRemoteUID], 0,
				backup.Spec.TransferCompression))

		return reconcile.Requeue()
	}

	largestCompletedPartNum, result := r.handleCompletedImportJobs(ctx, backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to handle completed import jobs")
	}

	// Requeue if the PV is smaller than the PVC. (This may be the case if pvc-autoresizer is used.)
	if isPVSmallerThanPVC(target.pv, target.pvc) {
		logger.Info("waiting for the PV to be expanded to the size the PVC requests",
			"pvSize", target.pv.Spec.Capacity.Storage().String(), "pvcSize", target.pvc.Spec.Resources.Requests.Storage().String())

		return reconcile.Requeue()
	}

	if result := r.updateStatusManifests(ctx, backup, target.pv, target.pvc); result.ShouldReturn() {
		return result.WrapIfError("failed to update status manifests")
	}

	// Must run before lockVolume below: otherwise a low priority backup would hold the
	// lock for as long as it keeps waiting.
	if wait, err := r.shouldWaitForHigherPriorityImport(ctx, backup); err != nil {
		return reconcile.Failed("failed to check backup priority: %w", err)
	} else if wait {
		logger.Info("waiting for higher priority backups to be imported first")

		return reconcile.SlowRequeue()
	}

	succeed, result := r.lockVolume(ctx, target.poolName, target.imageName, string(backup.GetUID()))
	if result.ShouldReturn() {
		return result.WrapIfError("failed to lock the volume")
	}
	if !succeed {
		logger.Info("the volume is locked by another process", "uid", string(backup.GetUID()))

		return reconcile.Requeue()
	}

	if result := r.reconcileZeroOutJob(ctx, backup, target); result.ShouldReturn() {
		return result.WrapIfError("failed to reconcile zeroout Job")
	}

	if result := r.reconcileImportJob(ctx, backup, target, largestCompletedPartNum); result.ShouldReturn() {
		return result.WrapIfError("failed to reconcile import Job")
	}

	if result := r.unlockVolume(ctx, target.poolName, target.imageName, string(backup.GetUID())); result.ShouldReturn() {
		return result.WrapIfError("failed to unlock the volume")
	}

	if result := r.markSecondarySnapshotCaptured(ctx, backup, target); result.ShouldReturn() {
		return result.WrapIfError("failed to mark the secondary as snapshot captured")
	}

	return nil
}

func (r *MantleBackupReconciler) doesMantleBackupHaveSyncModeAnnot(backup *mantlev1.MantleBackup) bool {
	annots := backup.GetAnnotations()
	syncMode, ok := annots[annotSyncMode]

	return ok && (syncMode == syncModeFull || syncMode == syncModeIncremental)
}

func (r *MantleBackupReconciler) prepareObjectStorageClient(ctx context.Context) *reconcile.Result {
	if r.objectStorageClient != nil {
		return nil
	}

	var caPEMCerts []byte

	if r.objectStorageSettings.CACertConfigMap != nil {
		var cm corev1.ConfigMap
		if err := r.Get(
			ctx, types.NamespacedName{
				Name:      *r.objectStorageSettings.CACertConfigMap,
				Namespace: r.managedCephClusterID,
			},
			&cm,
		); err != nil {
			return reconcile.Failed("failed to get ConfigMap for ca-cert-key: %w", err)
		}

		caPEMCertsString, ok := cm.Data[*r.objectStorageSettings.CACertKey]
		if !ok {
			return reconcile.Failed("ca-cert-key not found in ConfigMap: %s", *r.objectStorageSettings.CACertConfigMap)
		}
		caPEMCerts = []byte(caPEMCertsString)
	}

	var envSecret corev1.Secret
	if err := r.Get(
		ctx,
		types.NamespacedName{Name: r.envSecret, Namespace: r.managedCephClusterID},
		&envSecret,
	); err != nil {
		return reconcile.Failed("failed to get env-secret: %w", err)
	}
	accessKeyID, ok := envSecret.Data[envAWSAccessKeyID]
	if !ok {
		return reconcile.Failed("failed to find AWS_ACCESS_KEY_ID in env-secret")
	}
	secretAccessKey, ok := envSecret.Data[envAWSSecretAccessKey]
	if !ok {
		return reconcile.Failed("failed to find AWS_SECRET_ACCESS_KEY in env-secret")
	}

	var err error
	r.objectStorageClient, err = objectstorage.NewS3Bucket(
		ctx,
		r.objectStorageSettings.BucketName,
		r.objectStorageSettings.Endpoint,
		string(accessKeyID),
		string(secretAccessKey),
		caPEMCerts,
	)
	if err != nil {
		return reconcile.Failed("failed to create object storage client: %w", err)
	}
	log.FromContext(ctx).Info("created the object storage client",
		"endpoint", r.objectStorageSettings.Endpoint, "bucket", r.objectStorageSettings.BucketName)

	return nil
}

func (r *MantleBackupReconciler) isExportDataAlreadyUploaded(
	ctx context.Context,
	target *mantlev1.MantleBackup,
	index int,
) (bool, *reconcile.Result) {
	key := MakeObjectNameOfExportedData(target.GetName(), target.GetAnnotations()[domain.AnnotRemoteUID], index, target.Spec.TransferCompression)
	uploaded, err := r.objectStorageClient.Exists(ctx, key)
	if err != nil {
		return false, reconcile.Failed("failed to check if an object exists in the object storage: %s: %w", key, err)
	}

	return uploaded, nil
}

func (r *MantleBackupReconciler) handleCompletedImportJobs(ctx context.Context, backup *mantlev1.MantleBackup) (int, *reconcile.Result) {
	return r.handleCompletedJobsOfComponent(ctx, backup, labelComponentImportJob, MantleImportJobPrefix, nil)
}

func isPVSmallerThanPVC(
	pv *corev1.PersistentVolume,
	pvc *corev1.PersistentVolumeClaim,
) bool {
	return pv.Spec.Capacity.Storage().Cmp(*pvc.Spec.Resources.Requests.Storage()) == -1
}

func (r *MantleBackupReconciler) updateStatusManifests(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	pv *corev1.PersistentVolume,
	pvc *corev1.PersistentVolumeClaim,
) *reconcile.Result {
	if backup.Status.PVManifest != "" || backup.Status.PVCManifest != "" {
		return nil
	}

	if err := updateStatus(ctx, r.Client, backup, func() error {
		pvJSON, err := json.Marshal(*pv)
		if err != nil {
			return err
		}
		backup.Status.PVManifest = string(pvJSON)

		pvcJSON, err := json.Marshal(*pvc)
		if err != nil {
			return err
		}
		backup.Status.PVCManifest = string(pvcJSON)

		return nil
	}); err != nil {
		return reconcile.Failed("failed to update status manifests: %w", err)
	}
	log.FromContext(ctx).Info("stored the PV and PVC manifests in the status")

	return nil
}

// lockVolume adds a lock to the specified RBD volume if the lock is not already held.
// It returns true if the lock is held by this caller, false if another lock is held.
func (r *MantleBackupReconciler) lockVolume(
	ctx context.Context,
	poolName, imageName, lockID string,
) (bool, *reconcile.Result) {
	// Add a lock.
	if errAdd := r.ceph.RBDLockAdd(poolName, imageName, lockID); errAdd != nil {
		locks, errLs := r.ceph.RBDLockLs(poolName, imageName)
		if errLs != nil {
			return false, reconcile.Failed("failed to add a lock and list locks on volume %s/%s: %w", poolName, imageName, errors.Join(errAdd, errLs))
		}

		switch len(locks) {
		case 0:
			// It may have been unlocked after the lock failed, but since other causes are also possible, an error is returned.
			return false, reconcile.Failed("failed to add a lock to the volume %s/%s: %w", poolName, imageName, errAdd)

		case 1:
			if locks[0].LockID == lockID {
				// Already locked by this MB.
				return true, nil
			}
			// Locked by another process.
			return false, nil

		default:
			// Multiple locks found; unexpected state.
			return false, reconcile.Failed("multiple locks found on volume %s/%s after failed lock attempt(%v)", poolName, imageName, locks)
		}
	}

	// Locked
	log.FromContext(ctx).Info("acquired the volume lock", "lockID", lockID)

	return true, nil
}

// unlockVolume removes the specified lock from the RBD volume if the lock is held.
// No action is taken if the lock is not found.
func (r *MantleBackupReconciler) unlockVolume(
	ctx context.Context,
	poolName, imageName, lockID string,
) *reconcile.Result {
	// List up locks to check if the lock is held.
	locks, err := r.ceph.RBDLockLs(poolName, imageName)
	if err != nil {
		return reconcile.Failed("failed to list locks of the volume %s/%s: %w", poolName, imageName, err)
	}

	if len(locks) >= 2 {
		return reconcile.Failed("multiple locks found on volume %s/%s when unlocking (%v)", poolName, imageName, locks)
	}

	for _, lock := range locks {
		if lock.LockID == lockID {
			// Unlock
			if err := r.ceph.RBDLockRm(poolName, imageName, lock); err != nil {
				return reconcile.Failed("failed to remove the lock from the volume %s/%s: %w", poolName, imageName, err)
			}
			log.FromContext(ctx).Info("released the volume lock", "lockID", lockID)

			return nil
		}
	}

	// Already unlocked.
	return nil
}

func (r *MantleBackupReconciler) reconcileZeroOutJob(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	snapshotTarget *snapshotTarget,
) *reconcile.Result {
	if backup.GetAnnotations()[annotSyncMode] != syncModeFull {
		return nil
	}

	// To run the zeroout job, the backup target volume must be accessed as a block device.
	// In most cases, the backup target volume is accessed via filesystem type PV, and it
	// cannot be accesses as a block device. Therefore, we use ceph-csi static PVC/PV
	// to create a separate PVC/PV that accesses the same underlying RBD image as
	// a block device.
	// ref. https://github.com/ceph/ceph-csi/blob/8a82b6e76f2c620fceec2d49659d00c97c6ddbbe/docs/static-pvc.md
	if result := r.createStaticPVIfNotExists(
		ctx,
		snapshotTarget.pv,
		snapshotTarget.pv.Spec.CSI.VolumeAttributes["imageName"],
		snapshotTarget.pv.Spec.Capacity,
		MakeZeroOutPVName(backup),
		MakeZeroOutPVCName(backup),
		labelComponentZeroOutVolume,
		false,
	); result.ShouldReturn() {
		return result.WrapIfError("failed to create a static PV for zeroout")
	}

	if result := r.createStaticPVCIfNotExists(
		ctx,
		MakeZeroOutPVCName(backup),
		MakeZeroOutPVName(backup),
		labelComponentZeroOutVolume,
		snapshotTarget.pvc.Spec.Resources,
	); result.ShouldReturn() {
		return result.WrapIfError("failed to create a static PVC for zeroout")
	}

	if result := r.createOrUpdateZeroOutJob(ctx, backup); result.ShouldReturn() {
		return result.WrapIfError("failed to create or update zeroout Job")
	}

	completed, result := r.hasZeroOutJobCompleted(ctx, backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to check if the zeroout Job has completed")
	}
	if completed {
		return nil
	}
	log.FromContext(ctx).Info("waiting for the zeroout Job to complete", "job", MakeZeroOutJobName(backup))

	return reconcile.Requeue()
}

// createStaticPVIfNotExists creates a static PersistentVolume (PV) if it does not exist.
// It copies relevant CSI and metadata fields from the basePV, sets the provided volume handle,
// capacity, and component label, and ensures the PV is configured for static provisioning.
//
// Parameters:
//
//	ctx           - context for the API calls
//	basePV        - source PV to copy CSI and metadata fields from
//	volume        - volume handle to assign to the new PV
//	capacity      - resource capacity for the PV
//	newPvName     - name for the new PV
//	componentName - label value for the component
//	addFlatten    - whether to add deep-flatten feature to the volume attributes
func (r *MantleBackupReconciler) createStaticPVIfNotExists(
	ctx context.Context,
	basePV *corev1.PersistentVolume,
	volume string,
	capacity corev1.ResourceList,
	newPvName, pvcName, componentName string,
	addFlatten bool,
) *reconcile.Result {
	if basePV.Spec.CSI == nil {
		return reconcile.Failed("PV is not a CSI volume")
	}
	feature := basePV.Spec.CSI.VolumeAttributes["imageFeatures"]
	if addFlatten {
		if len(feature) > 0 {
			feature = feature + ",deep-flatten"
		} else {
			feature = "deep-flatten"
		}
	}

	err := r.Create(ctx, &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: newPvName,
			Labels: map[string]string{
				labelAppNameKey:   labelAppNameValue,
				labelComponentKey: componentName,
			},
		},
		Spec: corev1.PersistentVolumeSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Capacity:    capacity,
			// Set ClaimRef to bind only to the specific PVC.
			ClaimRef: &corev1.ObjectReference{
				Namespace: r.managedCephClusterID,
				Name:      pvcName,
			},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			// No StorageClass to indicate static provisioning.
			StorageClassName: "",
			VolumeMode:       new(corev1.PersistentVolumeBlock),

			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					Driver:             basePV.Spec.CSI.Driver,
					NodeStageSecretRef: basePV.Spec.CSI.NodeStageSecretRef,
					VolumeAttributes: map[string]string{
						"clusterID":     basePV.Spec.CSI.VolumeAttributes["clusterID"],
						"imageFeatures": feature,
						"imageFormat":   basePV.Spec.CSI.VolumeAttributes["imageFormat"],
						"pool":          basePV.Spec.CSI.VolumeAttributes["pool"],
						"staticVolume":  staticVolumeValue,
					},
					VolumeHandle: volume,
				},
			},
		},
	})

	if err != nil {
		// Ignore AlreadyExists error
		if aerrors.IsAlreadyExists(err) {
			return nil
		}

		return reconcile.Failed("failed to create PV %s: %w", newPvName, err)
	}
	log.FromContext(ctx).Info("created a static PV", "pv", newPvName, "volume", volume)

	return nil
}

// createStaticPVCIfNotExists creates a PersistentVolumeClaim (PVC) for binding to a static PersistentVolume (PV) if it does not
// exist. This function configures the PVC to reference the specified static PV, sets labels,
// access modes, storage class, and resource requirements for static volume provisioning.
//
// Parameters:
//
//	ctx           - context for the API calls
//	pvcName       - name for the new or updated PVC
//	pvName        - name of the static PV to bind to
//	componentName - label value for the component
//	resources     - resource requirements for the PVC
func (r *MantleBackupReconciler) createStaticPVCIfNotExists(
	ctx context.Context,
	pvcName, pvName, componentName string,
	resources corev1.VolumeResourceRequirements,
) *reconcile.Result {
	err := r.Create(ctx, &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: r.managedCephClusterID,
			Name:      pvcName,
			Labels: map[string]string{
				labelAppNameKey:   labelAppNameValue,
				labelComponentKey: componentName,
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   resources,
			// No StorageClass to indicate static provisioning.
			// and ensure this PVC statically binds to the specific PV.
			StorageClassName: new(""),
			VolumeName:       pvName,
			VolumeMode:       new(corev1.PersistentVolumeBlock),
		},
	})

	if err != nil {
		// Ignore AlreadyExists error
		if aerrors.IsAlreadyExists(err) {
			return nil
		}

		return reconcile.Failed("failed to create PVC %s: %w", pvcName, err)
	}
	log.FromContext(ctx).Info("created a static PVC", "pvc", pvcName, "pv", pvName)

	return nil
}

// createOrUpdateZeroOutJob creates or updates a Job that runs `blkdiscard -z`
// on the backup target volume before a full backup. This achieves the following:
//   - Zero-fills the volume to erase any stale data that existed before the backup.
//   - Releases the storage space that was allocated for that stale data.
//   - Eliminates the risk of stale data causing issues in subsequent processing.
//
// The reason `blkdiscard -z` is used instead of plain `blkdiscard`:
//   - `blkdiscard` does not guarantee that existing data is actually erased.
//   - `blkdiscard -z`, like `blkdiscard`, releases all regions, but also zero-fills them.
//
// ref. https://www.spinics.net/lists/ceph-devel/msg61800.html
func (r *MantleBackupReconciler) createOrUpdateZeroOutJob(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) *reconcile.Result {
	var job batchv1.Job
	job.SetName(MakeZeroOutJobName(backup))
	job.SetNamespace(r.managedCephClusterID)
	if _, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
		labels := job.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelAppNameKey] = labelAppNameValue
		labels[labelComponentKey] = labelComponentZeroOutJob
		job.SetLabels(labels)

		job.Spec.BackoffLimit = new(int32(65535))

		if !job.CreationTimestamp.IsZero() {
			return nil
		}
		r.setJobPodLabels(&job)

		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyOnFailure

		job.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:  "zeroout",
				Image: r.podImage,
				Command: []string{
					bashPath,
					"-c",
					`
set -e
blkdiscard -z /dev/zeroout-rbd
`,
				},
				SecurityContext: &corev1.SecurityContext{
					Privileged: new(true),
					RunAsGroup: new(int64(0)),
					RunAsUser:  new(int64(0)),
				},
				VolumeDevices: []corev1.VolumeDevice{
					{
						Name:       "zeroout-rbd",
						DevicePath: "/dev/zeroout-rbd",
					},
				},
				ImagePullPolicy: corev1.PullIfNotPresent,
			},
		}

		job.Spec.Template.Spec.Volumes = []corev1.Volume{
			{
				Name: "zeroout-rbd",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: MakeZeroOutPVCName(backup),
					},
				},
			},
		}

		return nil
	}); err != nil {
		return reconcile.Failed("failed to create or update zeroout Job: %w", err)
	}

	return nil
}

func (r *MantleBackupReconciler) createOrUpdateVerifyJob(ctx context.Context, jobName, pvcName string) *reconcile.Result {
	var job batchv1.Job
	job.SetName(jobName)
	job.SetNamespace(r.managedCephClusterID)
	_, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
		labels := job.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelAppNameKey] = labelAppNameValue
		labels[labelComponentKey] = labelComponentVerifyJob
		job.SetLabels(labels)

		job.Spec.BackoffLimit = new(int32(65535))

		if !job.CreationTimestamp.IsZero() {
			return nil
		}
		r.setJobPodLabels(&job)

		/*
			According to the e2fsck man page:

			> The exit code returned by e2fsck is the sum of the following conditions:
			>      0    - No errors
			>      1    - File system errors corrected
			>      2    - File system errors corrected, system should
			>             be rebooted
			>      4    - File system errors left uncorrected
			>      8    - Operational error
			>      16   - Usage or syntax error
			>      32   - E2fsck canceled by user request
			>      128  - Shared library error

			We should retry e2fsck when it's canceled by signals like SIGTERM or
			SIGINT, so the expected failure exit codes should NOT include
			numbers that have bit 5 (value 32) set. In addition, when e2fsck is
			killed by SIGKILL, it will return a code larger than 128.  We should
			retry in that case as well. To sum up, we should set the expected
			failure exit codes to [1,32).
		*/
		expectedFailureExitCodes := []int32{}
		for i := 1; i < 32; i++ {
			expectedFailureExitCodes = append(expectedFailureExitCodes, int32(i))
		}
		job.Spec.PodFailurePolicy = &batchv1.PodFailurePolicy{
			Rules: []batchv1.PodFailurePolicyRule{
				{
					Action: batchv1.PodFailurePolicyActionFailJob,
					OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
						ContainerName: new("verify"),
						Operator:      batchv1.PodFailurePolicyOnExitCodesOpIn,
						Values:        expectedFailureExitCodes,
					},
				},
			},
		}

		job.Spec.Template.Spec.Containers = []corev1.Container{
			{
				Name:  "verify",
				Image: r.podImage,
				Command: []string{
					bashPath,
					"-c",
					// The first e2fsck with -E journal_only is to replay the
					// journal and it may return non zero if there are errors
					// that need to be fixed.
					`
set -eux -o pipefail
/usr/sbin/e2fsck -y -E journal_only /dev/verify-rbd || true
/usr/sbin/e2fsck -fnv /dev/verify-rbd
`,
				},
				SecurityContext: &corev1.SecurityContext{
					Privileged: new(true),
					RunAsGroup: new(int64(0)),
					RunAsUser:  new(int64(0)),
				},
				VolumeDevices: []corev1.VolumeDevice{
					{
						Name:       "verify-rbd",
						DevicePath: "/dev/verify-rbd",
					},
				},
				ImagePullPolicy: corev1.PullIfNotPresent,
			},
		}

		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyNever

		job.Spec.Template.Spec.Volumes = []corev1.Volume{
			{
				Name: "verify-rbd",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: pvcName,
					},
				},
			},
		}

		return nil
	})

	if err != nil {
		return reconcile.Failed("failed to create or update verify job %s: %w", jobName, err)
	}

	return nil
}

func (r *MantleBackupReconciler) hasZeroOutJobCompleted(ctx context.Context, backup *mantlev1.MantleBackup) (bool, *reconcile.Result) {
	var job batchv1.Job
	if err := r.Get(
		ctx,
		types.NamespacedName{Name: MakeZeroOutJobName(backup), Namespace: r.managedCephClusterID},
		&job,
	); err != nil {
		if aerrors.IsNotFound(err) {
			return false, nil // The cache must be stale. Let's just requeue.
		}

		return false, reconcile.Failed("failed to get zeroout Job: %w", err)
	}

	if IsJobConditionTrue(job.Status.Conditions, batchv1.JobComplete) {
		return true, nil
	}

	return false, nil
}

// reconcileImportJob ensures that the import Job for the next part is created if the previous parts have been imported.
// It checks if all import Jobs are completed and whether the export data for the next part is already uploaded.
func (r *MantleBackupReconciler) reconcileImportJob(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	snapshotTarget *snapshotTarget,
	largestCompletedPartNum int,
) *reconcile.Result {
	logger := log.FromContext(ctx)
	logger.Info("reconciling import job", "largestCompletedPartNum", largestCompletedPartNum)

	partNum := largestCompletedPartNum + 1

	// Check that all import Jobs are completed
	finalPartNum, result := r.getNumberOfParts(backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to calculate num of export data parts")
	}
	if partNum == finalPartNum {
		logger.Info("all import Jobs have completed", "numParts", finalPartNum)

		return nil
	}

	// Check that the export data is already uploaded.
	uploaded, result := r.isExportDataAlreadyUploaded(ctx, backup, partNum)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to check if part of export data is not already uploaded: %d", partNum)
	}
	if !uploaded {
		logger.Info("export data for the next part is not yet uploaded", "partNum", partNum, "numParts", finalPartNum,
			"objectName", MakeObjectNameOfExportedData(backup.GetName(), backup.GetAnnotations()[domain.AnnotRemoteUID], partNum,
				backup.Spec.TransferCompression))

		return reconcile.Requeue()
	}

	// check if a new import Job can be created
	ok, result := r.canNewImportJobBeCreated(ctx)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to check if a new import Job can be created")
	}
	if !ok {
		logger.Info("waiting for a free import Job slot", "maxImportJobs", r.secondarySettings.MaxImportJobs)

		return reconcile.Requeue()
	}

	// create or update an import Job
	if result := r.createOrUpdateImportJob(ctx, backup, snapshotTarget, partNum); result.ShouldReturn() {
		return result.WrapIfError("failed to create or update import Job")
	}
	logger.Info("waiting for the import Job to complete", "job", MakeImportJobName(backup, partNum), "numParts", finalPartNum)

	return reconcile.Requeue()
}

func (r *MantleBackupReconciler) createOrUpdateImportJob(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	snapshotTarget *snapshotTarget,
	partNum int,
) *reconcile.Result {
	if backup.Status.TransferPartSize == nil {
		return reconcile.Failed("status.transferPartSize is nil")
	}
	transferPartSize, ok := backup.Status.TransferPartSize.AsInt64()
	if !ok {
		return reconcile.Failed("status.transferPartSize can't be converted to int64")
	}

	script := os.Getenv(EnvImportJobScript)
	if script == "" {
		script = EmbedJobImportScript
	}

	var job batchv1.Job

	job.SetName(MakeImportJobName(backup, partNum))
	job.SetNamespace(r.managedCephClusterID)

	if _, err := ctrl.CreateOrUpdate(ctx, r.Client, &job, func() error {
		labels := job.GetLabels()
		if labels == nil {
			labels = map[string]string{}
		}
		labels[labelAppNameKey] = labelAppNameValue
		labels[labelComponentKey] = labelComponentImportJob
		job.SetLabels(labels)

		job.Spec.BackoffLimit = new(int32(65535))

		// create replacement Pods only when the terminating Pod is fully terminal
		// because import Jobs assume there are no other concurrent processes to the same data.
		job.Spec.PodReplacementPolicy = new(batchv1.Failed)

		if !job.CreationTimestamp.IsZero() {
			return nil
		}
		r.setJobPodLabels(&job)

		job.Spec.Template.Spec.SecurityContext = &corev1.PodSecurityContext{
			RunAsGroup:   new(nonRootGroupID),
			RunAsNonRoot: new(true),
			RunAsUser:    new(nonRootUserID),
		}

		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyOnFailure

		if r.secondarySettings != nil {
			job.Spec.Template.Spec.Affinity = r.secondarySettings.ImportJobAffinity
		}

		sourceBackupName := backup.GetAnnotations()[annotDiffFrom]
		if partNum != 0 {
			sourceBackupName = MakeMiddleSnapshotName(backup, partNum*int(transferPartSize))
		}

		container := corev1.Container{
			Name:    "import",
			Command: []string{bashPath, "-c", script},
			Env: []corev1.EnvVar{
				{
					Name: "ROOK_CEPH_USERNAME",
					ValueFrom: &corev1.EnvVarSource{
						SecretKeyRef: &corev1.SecretKeySelector{
							Key: "ceph-username",
							LocalObjectReference: corev1.LocalObjectReference{
								Name: rookCephMonName,
							},
						},
					},
				},
				{
					Name:  "POOL_NAME",
					Value: snapshotTarget.pv.Spec.CSI.VolumeAttributes["pool"],
				},
				{
					Name:  "DST_IMAGE_NAME",
					Value: snapshotTarget.imageName,
				},
				{
					Name:  "FROM_SNAP_NAME",
					Value: sourceBackupName,
				},
				{
					Name:  "OBJ_NAME",
					Value: MakeObjectNameOfExportedData(backup.GetName(), backup.GetAnnotations()[domain.AnnotRemoteUID], partNum, backup.Spec.TransferCompression),
				},
				{
					Name:  "BUCKET_NAME",
					Value: r.objectStorageSettings.BucketName,
				},
				{
					Name:  "OBJECT_STORAGE_ENDPOINT",
					Value: r.objectStorageSettings.Endpoint,
				},
				{
					Name: envAWSAccessKeyID,
					ValueFrom: &corev1.EnvVarSource{
						SecretKeyRef: &corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{
								Name: r.envSecret,
							},
							Key: envAWSAccessKeyID,
						},
					},
				},
				{
					Name: envAWSSecretAccessKey,
					ValueFrom: &corev1.EnvVarSource{
						SecretKeyRef: &corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{
								Name: r.envSecret,
							},
							Key: envAWSSecretAccessKey,
						},
					},
				},
				{
					Name:  envPartNum,
					Value: strconv.Itoa(partNum),
				},
				{
					Name:  envTransferCompression,
					Value: backup.Spec.TransferCompression,
				},
			},
			Image:           r.podImage,
			ImagePullPolicy: corev1.PullIfNotPresent,
			VolumeMounts: []corev1.VolumeMount{
				{
					MountPath: "/etc/ceph",
					Name:      volumeCephConfig,
				},
				{
					MountPath: "/etc/rook",
					Name:      volumeMonEndpoint,
				},
				{
					MountPath: "/var/lib/rook-ceph-mon",
					Name:      volumeCephAdminSecret,
					ReadOnly:  true,
				},
			},
		}

		if r.objectStorageSettings.CACertConfigMap != nil {
			container.Env = append(
				container.Env,
				corev1.EnvVar{
					Name:  "CERT_FILE",
					Value: filepath.Join("/mantle_ca_cert", *r.objectStorageSettings.CACertKey),
				},
			)
			container.VolumeMounts = append(
				container.VolumeMounts,
				corev1.VolumeMount{
					MountPath: "/mantle_ca_cert",
					Name:      volumeCACert,
				},
			)
		}

		job.Spec.Template.Spec.Containers = []corev1.Container{container}

		job.Spec.Template.Spec.Volumes = []corev1.Volume{
			{
				Name: volumeCephAdminSecret,
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName: rookCephMonName,
						Optional:   new(false),
						Items: []corev1.KeyToPath{{
							Key:  "ceph-secret",
							Path: "secret.keyring",
						}},
					},
				},
			},
			{
				Name: volumeMonEndpoint,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						Items: []corev1.KeyToPath{
							{
								Key:  "data",
								Path: "mon-endpoints",
							},
						},
						LocalObjectReference: corev1.LocalObjectReference{
							Name: "rook-ceph-mon-endpoints",
						},
					},
				},
			},
			{
				Name: volumeCephConfig,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			},
		}

		if r.objectStorageSettings.CACertConfigMap != nil {
			job.Spec.Template.Spec.Volumes = append(job.Spec.Template.Spec.Volumes, corev1.Volume{
				Name: volumeCACert,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: *r.objectStorageSettings.CACertConfigMap,
						},
					},
				},
			})
		}

		return nil
	}); err != nil {
		return reconcile.Failed("failed to create or update import Job: %w", err)
	}

	return nil
}

// markSecondarySnapshotCaptured marks the MantleBackup SnapshotCaptured as True.
func (r *MantleBackupReconciler) markSecondarySnapshotCaptured(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	snapshotTarget *snapshotTarget,
) *reconcile.Result {
	// Find the RBD snapshot created for the imported backup.
	snapshot, err := ceph.FindRBDSnapshot(
		r.ceph,
		snapshotTarget.poolName,
		snapshotTarget.imageName,
		backup.GetName(),
	)
	if err != nil {
		return reconcile.Failed("failed to find imported RBD snapshot: %w", err)
	}

	// Update the status of the MantleBackup to set True to the SnapshotCaptured condition.
	if err := updateStatus(ctx, r.Client, backup, func() error {
		backup.Status.SnapID = &snapshot.Id
		meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
			Type:   mantlev1.BackupConditionSnapshotCaptured,
			Status: metav1.ConditionTrue,
			Reason: mantlev1.ConditionReasonSnapshotCapturedNoProblem,
		})

		return nil
	}); err != nil {
		return reconcile.Failed("failed to update MantleBackup status: %w", err)
	}
	log.FromContext(ctx).Info("succeeded to import a backup", "snapID", snapshot.Id)

	return nil
}

func (r *MantleBackupReconciler) primaryCleanup(
	ctx context.Context,
	target *mantlev1.MantleBackup,
) *reconcile.Result {
	diffFrom, ok := target.GetAnnotations()[annotDiffFrom]
	if ok {
		var source mantlev1.MantleBackup
		if err := r.Get(
			ctx,
			types.NamespacedName{Name: diffFrom, Namespace: target.GetNamespace()},
			&source,
		); err != nil {
			return reconcile.Failed("failed to get source MantleBackup: %w", err)
		}
		delete(source.GetAnnotations(), annotDiffTo)
		if err := r.Update(ctx, &source); err != nil {
			return reconcile.Failed("failed to update source MantleBackup: %w", err)
		}
	}

	if result := r.deleteAllExportJobs(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete export Jobs")
	}

	if result := r.deleteAllUploadJobs(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete upload Jobs")
	}

	if result := r.deleteAllExportDataPVCs(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete export data PVCs")
	}

	if result := r.deleteVerifyJob(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete verify Job")
	}
	if result := r.deleteVerifyPVC(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete verify PVC")
	}
	if result := r.deleteVerifyPV(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete verify PV")
	}
	if result := r.deleteVerifyRBDImage(target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete verify RBD image")
	}

	delete(target.GetAnnotations(), annotDiffFrom)
	delete(target.GetAnnotations(), annotSyncMode)
	if err := r.Update(ctx, target); err != nil {
		return reconcile.Failed("failed to delete annotations of diff-from and sync-mode: %w", err)
	}

	return nil
}

func (r *MantleBackupReconciler) getNumberOfPartsForResourceDeletion(backup *mantlev1.MantleBackup) (int, *reconcile.Result) {
	if backup.Status.SnapSize == nil || backup.Status.TransferPartSize == nil {
		return 0, nil
	}

	return r.getNumberOfParts(backup)
}

func (r *MantleBackupReconciler) deleteAllJobsOfComponent(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
	makeJobName func(*mantlev1.MantleBackup, int) string,
) *reconcile.Result {
	numParts, result := r.getNumberOfPartsForResourceDeletion(backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get the number of the parts of the exported data")
	}

	for partNum := range numParts {
		var job batchv1.Job
		job.SetName(makeJobName(backup, partNum))
		job.SetNamespace(r.managedCephClusterID)
		if err := r.Delete(ctx, &job, &client.DeleteOptions{
			PropagationPolicy: new(metav1.DeletePropagationBackground),
		}); err != nil && !aerrors.IsNotFound(err) {
			return reconcile.Failed("failed to delete Job: %s/%s: %w", job.GetNamespace(), job.GetName(), err)
		}
	}

	return nil
}

func (r *MantleBackupReconciler) deleteAllExportJobs(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	return r.deleteAllJobsOfComponent(ctx, backup, MakeExportJobName)
}

func (r *MantleBackupReconciler) deleteAllUploadJobs(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	return r.deleteAllJobsOfComponent(ctx, backup, MakeUploadJobName)
}

func (r *MantleBackupReconciler) deleteAllExportDataPVCs(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	numParts, result := r.getNumberOfPartsForResourceDeletion(backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get the number of the parts of the exported data")
	}

	for partNum := range numParts {
		pvc := corev1.PersistentVolumeClaim{}
		pvc.SetName(MakeExportDataPVCName(backup, partNum))
		pvc.SetNamespace(r.managedCephClusterID)
		if err := r.Delete(ctx, &pvc, &client.DeleteOptions{
			PropagationPolicy: new(metav1.DeletePropagationBackground),
		}); err != nil && !aerrors.IsNotFound(err) {
			return reconcile.Failed("failed to delete PVC: %s/%s: %w", pvc.GetNamespace(), pvc.GetName(), err)
		}
	}

	return nil
}

func (r *MantleBackupReconciler) deleteVerifyJob(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	var job batchv1.Job
	job.SetName(MakeVerifyJobName(backup))
	job.SetNamespace(r.managedCephClusterID)
	if err := r.Delete(ctx, &job, &client.DeleteOptions{
		PropagationPolicy: new(metav1.DeletePropagationBackground),
	}); err != nil && !aerrors.IsNotFound(err) {
		return reconcile.Failed("failed to delete verify Job: %s/%s: %w", job.GetNamespace(), job.GetName(), err)
	}

	return nil
}

func (r *MantleBackupReconciler) deleteVerifyPV(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	var pv corev1.PersistentVolume
	pv.SetName(MakeVerifyPVName(backup))
	if err := r.Delete(ctx, &pv); err != nil && !aerrors.IsNotFound(err) {
		return reconcile.Failed("failed to delete verify PV: %w", err)
	}

	return nil
}

func (r *MantleBackupReconciler) deleteVerifyPVC(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	var pvc corev1.PersistentVolumeClaim
	pvc.SetName(MakeVerifyPVCName(backup))
	pvc.SetNamespace(r.managedCephClusterID)
	if err := r.Delete(ctx, &pvc); err != nil && !aerrors.IsNotFound(err) {
		return reconcile.Failed("failed to delete verify PVC: %w", err)
	}

	return nil
}

func (r *MantleBackupReconciler) deleteVerifyRBDImage(backup *mantlev1.MantleBackup) *reconcile.Result {
	if backup.Status.PVManifest == "" {
		// The RBD image for verification is created after the PV manifest is stored in the status.
		// Thus, when the PV manifest is missing, the RBD image hasn't been created, so we can safely return nil.
		return nil
	}
	var pv corev1.PersistentVolume
	if err := json.Unmarshal([]byte(backup.Status.PVManifest), &pv); err != nil {
		return reconcile.Failed("failed to unmarshal PV manifest: %w", err)
	}
	pool := pv.Spec.CSI.VolumeAttributes["pool"]
	if pool == "" {
		return reconcile.Failed("pool name is missing in the PV manifest")
	}
	image := MakeVerifyImageName(backup)

	if err := deleteRBDImageAsynchronously(r.ceph, pool, image); err != nil {
		return reconcile.Failed("failed to delete verify RBD image: %w", err)
	}

	return nil
}

func (r *MantleBackupReconciler) secondaryCleanup(
	ctx context.Context,
	target *mantlev1.MantleBackup,
	deleteExportData bool,
) *reconcile.Result {
	logger := log.FromContext(ctx)
	logger.Info("starting cleanup in secondary", "deleteExportData", deleteExportData)

	// Delete the zeroout and import Jobs instead of waiting for them to finish:
	// they may never reach a terminal state (e.g. their Pods keep failing or
	// stay Pending), which would block the deletion forever. The RBD lock
	// below must not be released until they are gone.
	remaining, result := r.deleteImportAndZeroOutJobsForeground(ctx, target)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to stop import/zeroout Jobs")
	}
	if remaining {
		logger.Info("waiting for import/zeroout Jobs and their Pods to be deleted")

		return reconcile.Requeue()
	}

	// Defensively release any RBD lock startImport may still be holding, or
	// it would be stranded forever once this MantleBackup is deleted.
	// startImport releases the lock by itself once the import finishes, and
	// takes it only after storing status.PVManifest.
	if !target.IsSnapshotCaptured() && target.Status.PVManifest != "" {
		poolName, imageName, result := r.getPoolAndImageFromStatusPVManifest(target)
		if result.ShouldReturn() {
			return result.WrapIfError("failed to get pool and image from status.PVManifest")
		}

		images, err := r.ceph.RBDLs(poolName)
		if err != nil {
			return reconcile.Failed("failed to list RBD images in pool %s: %w", poolName, err)
		}
		if slices.Contains(images, imageName) {
			if result := r.unlockVolume(ctx, poolName, imageName, string(target.GetUID())); result.ShouldReturn() {
				return result.WrapIfError("failed to unlock the volume")
			}
		} else {
			logger.Info("RBD image not found; skipping unlock", "pool", poolName, "image", imageName)
		}
	}

	var zeroOutPVC corev1.PersistentVolumeClaim
	zeroOutPVC.SetName(MakeZeroOutPVCName(target))
	zeroOutPVC.SetNamespace(r.managedCephClusterID)
	if err := r.Delete(ctx, &zeroOutPVC); err != nil && !aerrors.IsNotFound(err) {
		return reconcile.Failed("failed to delete zeroout PVC: %w", err)
	}

	var zeroOutPV corev1.PersistentVolume
	zeroOutPV.SetName(MakeZeroOutPVName(target))
	if err := r.Delete(ctx, &zeroOutPV); err != nil && !aerrors.IsNotFound(err) {
		return reconcile.Failed("failed to delete zeroout PV: %w", err)
	}

	if result := r.deleteVerifyJob(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete verify Job")
	}
	if result := r.deleteVerifyPVC(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete verify PVC")
	}
	if result := r.deleteVerifyPV(ctx, target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete verify PV")
	}
	if result := r.deleteVerifyRBDImage(target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete verify RBD image")
	}

	if deleteExportData {
		if result := r.deleteAllExportedData(ctx, target); result.ShouldReturn() {
			return result.WrapIfError("failed to delete exported data in the object storage")
		}
	}

	// Remove the diff-to annotation from the diff origin only here, after the
	// zeroout and import Jobs are gone above: until then, an import Job may
	// still use the snapshot of the diff origin.
	diffFrom, ok := target.GetAnnotations()[annotDiffFrom]
	if ok {
		var source mantlev1.MantleBackup
		err := r.Get(
			ctx,
			types.NamespacedName{Name: diffFrom, Namespace: target.GetNamespace()},
			&source,
		)
		switch {
		case aerrors.IsNotFound(err):
			// A previous cleanup removed the diff-to annotation from the diff
			// origin but failed to update the target below, and the diff
			// origin was finalized in between. There is nothing left to
			// remove from it, so go on to update the target.
			logger.Info("the diff origin MantleBackup no longer exists", "diffFrom", diffFrom)
		case err != nil:
			return reconcile.Failed("failed to get source MantleBackup: %w", err)
		default:
			delete(source.GetAnnotations(), annotDiffTo)
			if err := r.Update(ctx, &source); err != nil {
				return reconcile.Failed("failed to update source MantleBackup: %w", err)
			}
		}
	}

	delete(target.GetAnnotations(), annotDiffFrom)
	delete(target.GetAnnotations(), annotSyncMode)
	if err := r.Update(ctx, target); err != nil {
		return reconcile.Failed("failed to update target MantleBackup: %w", err)
	}

	if result := r.deleteMiddleSnapshots(target); result.ShouldReturn() {
		return result.WrapIfError("failed to delete middle snapshots")
	}

	return nil
}

func (r *MantleBackupReconciler) deleteImportAndZeroOutJobsForeground(
	ctx context.Context,
	backup *mantlev1.MantleBackup,
) (bool, *reconcile.Result) {
	numParts, result := r.getNumberOfPartsForResourceDeletion(backup)
	if result.ShouldReturn() {
		return false, result.WrapIfError("failed to get the number of the parts of the exported data")
	}

	jobNames := []string{MakeZeroOutJobName(backup)}
	for partNum := range numParts {
		jobNames = append(jobNames, MakeImportJobName(backup, partNum))
	}

	remaining := false
	for _, jobName := range jobNames {
		var job batchv1.Job
		job.SetName(jobName)
		job.SetNamespace(r.managedCephClusterID)
		err := r.Delete(ctx, &job, &client.DeleteOptions{
			PropagationPolicy: new(metav1.DeletePropagationForeground),
		})
		switch {
		case err == nil:
			// Even with Foreground propagation, Delete returns without waiting
			// for the Pods to be gone, so the Job and its Pods may still exist.
			// Only NotFound ensures all of them are removed, so let's return
			// true in this case.
			remaining = true
		case !aerrors.IsNotFound(err):
			return false, reconcile.Failed("failed to delete Job: %s/%s: %w", job.GetNamespace(), jobName, err)
		}
	}

	return remaining, nil
}

func (r *MantleBackupReconciler) deleteAllExportedData(ctx context.Context, backup *mantlev1.MantleBackup) *reconcile.Result {
	numParts, result := r.getNumberOfPartsForResourceDeletion(backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get the number of the parts of the exported data")
	}

	for partNum := range numParts {
		key := MakeObjectNameOfExportedData(backup.GetName(), backup.GetAnnotations()[domain.AnnotRemoteUID], partNum, backup.Spec.TransferCompression)
		if err := r.objectStorageClient.Delete(ctx, key); err != nil {
			return reconcile.Failed("failed to delete exported data in the object storage: %s: %w", key, err)
		}
	}

	return nil
}

func (r *MantleBackupReconciler) deleteMiddleSnapshots(backup *mantlev1.MantleBackup) *reconcile.Result {
	// Check that middle snapshots can exist
	_, ok := backup.GetAnnotations()[domain.AnnotRemoteUID]
	if !ok {
		return nil
	}
	if backup.Status.PVManifest == "" || backup.Status.TransferPartSize == nil || backup.Status.SnapSize == nil {
		return nil
	}

	numParts, result := r.getNumberOfPartsForResourceDeletion(backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get number of parts: %s/%s", backup.GetNamespace(), backup.GetName())
	}

	transferPartSize, ok := backup.Status.TransferPartSize.AsInt64()
	if !ok {
		return reconcile.Failed("failed to get transferPartSize as int64: %s/%s", backup.GetNamespace(), backup.GetName())
	}

	pool, image, result := r.getPoolAndImageFromStatusPVManifest(backup)
	if result.ShouldReturn() {
		return result.WrapIfError("failed to get pool and image from status.PVManifest")
	}

	imageNames, err := r.ceph.RBDLs(pool)
	if err != nil {
		return reconcile.Failed("failed to list RBD images: %w", err)
	}

	var imageID string
	var snaps []ceph.RBDSnapshot
	if slices.Contains(imageNames, image) {
		info, err := r.ceph.RBDInfo(pool, image)
		if err != nil {
			return reconcile.Failed("failed to get RBD image info: %s: %s: %w", pool, image, err)
		}
		imageID = info.ID
		snaps, err = r.ceph.RBDSnapLs(pool, image)
		if err != nil {
			return reconcile.Failed("failed to list snapshots: %s: %s: %w", pool, image, err)
		}
	} else {
		trashList, err := r.ceph.RBDTrashLs(pool)
		if err != nil {
			return reconcile.Failed("failed to list RBD trash: %w", err)
		}
		for _, trash := range trashList {
			if trash.Name == image {
				imageID = trash.ID

				break
			}
		}
		if imageID == "" {
			// Image not found in active images or trash; snapshots are already gone.
			return nil
		}
		snaps, err = r.ceph.RBDSnapLsByID(pool, imageID)
		if err != nil {
			return reconcile.Failed("failed to list snapshots by ID: %s: %s: %w", pool, imageID, err)
		}
	}

	for i := range numParts {
		snapIndex := slices.IndexFunc(snaps, func(snap ceph.RBDSnapshot) bool {
			return snap.Name == MakeMiddleSnapshotName(backup, i*int(transferPartSize))
		})
		if snapIndex == -1 {
			continue
		}
		if err := r.ceph.RBDSnapRm(pool, imageID, snaps[snapIndex].Name); err != nil {
			return reconcile.Failed("failed to remove snapshot: %s: %s: %w", pool, image, err)
		}
	}

	return nil
}

func (r *MantleBackupReconciler) updateMantleBackupCondition(
	ctx context.Context,
	target *mantlev1.MantleBackup,
	conditionType string,
	status metav1.ConditionStatus,
	reason string,
) *reconcile.Result {
	// Update the status of the MantleBackup. Use Patch here because Update() is
	// likely to fail due to "the object has been modified" error.
	willBeApplied := target.DeepCopy()
	meta.SetStatusCondition(&willBeApplied.Status.Conditions, metav1.Condition{
		Type:   conditionType,
		Status: status,
		Reason: reason,
	})
	if err := r.Client.Status().Patch(ctx, willBeApplied, client.MergeFrom(target)); err != nil {
		return reconcile.Failed("failed to update MantleBackup condition by patch: %w", err)
	}

	return nil
}
