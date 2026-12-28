package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/internal/ceph"
	"github.com/cybozu-go/mantle/internal/controller/domain"
	"github.com/cybozu-go/mantle/internal/controller/internal/objectstorage"
	"github.com/cybozu-go/mantle/internal/controller/internal/reconcile"
	"github.com/cybozu-go/mantle/internal/controller/metrics"
	"github.com/cybozu-go/mantle/internal/testutil"
	"github.com/cybozu-go/mantle/pkg/controller/proto"
	"github.com/cybozu-go/mantle/test/util"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	aerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/kube-openapi/pkg/validation/strfmt"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	runtimemetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	dummyPoolName  = "dummy"
	dummyImageName = "dummy"
	dummyPVCName   = "dummy"

	testManagedCephClusterID = "test-cluster"
)

// customMatcherHelper is a helper for implementing custom gomock.Matcher instantly.
type customMatcherHelper struct {
	matcher  func(x any) bool
	describe string
}

var _ gomock.Matcher = &customMatcherHelper{}

func (c *customMatcherHelper) Matches(x any) bool {
	return c.matcher(x)
}

func (c *customMatcherHelper) String() string {
	return c.describe
}

func getEnvValue(envVarAry []corev1.EnvVar, name string) (string, error) {
	for _, env := range envVarAry {
		if env.Name == name {
			return env.Value, nil
		}
	}

	return "", errors.New("name not found")
}

func setJobCondition(job *batchv1.Job, condition batchv1.JobConditionType) {
	if job.Status.Conditions == nil {
		job.Status.Conditions = []batchv1.JobCondition{}
	}
	updated := false
	for i := range job.Status.Conditions {
		if job.Status.Conditions[i].Type == condition {
			job.Status.Conditions[i].Status = corev1.ConditionTrue
			updated = true

			break
		}
	}
	if !updated {
		job.Status.Conditions = append(job.Status.Conditions, batchv1.JobCondition{
			Type:   condition,
			Status: corev1.ConditionTrue,
		})
	}
}

func completeJob(ctx SpecContext, jobNamespace, jobName string) {
	GinkgoHelper()

	// Get Job
	var job batchv1.Job
	Eventually(ctx, func(g Gomega, ctx SpecContext) {
		err := k8sClient.Get(ctx,
			types.NamespacedName{Name: jobName, Namespace: jobNamespace}, &job)
		g.Expect(err).NotTo(HaveOccurred())
	}).Should(Succeed())

	// Make the Job complete
	setJobCondition(&job, batchv1.JobComplete)
	setJobCondition(&job, batchv1.JobSuccessCriteriaMet)
	if job.Status.StartTime == nil {
		job.Status.StartTime = &metav1.Time{
			Time: time.Now(),
		}
	}
	job.Status.CompletionTime = &metav1.Time{
		Time: time.Now(),
	}
	err := k8sClient.Status().Update(ctx, &job)
	Expect(err).NotTo(HaveOccurred())
}

// gatherGaugeValue returns the value of the gauge series matching name and labels,
// and whether it exists.
func gatherGaugeValue(name string, labels map[string]string) (float64, bool) {
	GinkgoHelper()

	m := gatherMetric(name, labels)
	if m == nil {
		return 0, false
	}

	return m.GetGauge().GetValue(), true
}

// gatherMetric returns the series matching name and labels, or nil if it does not exist.
func gatherMetric(name string, labels map[string]string) *dto.Metric {
	GinkgoHelper()

	mfs, err := runtimemetrics.Registry.Gather()
	Expect(err).NotTo(HaveOccurred())
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			match := true
			for k, v := range labels {
				if got[k] != v {
					match = false

					break
				}
			}
			if match {
				return m
			}
		}
	}

	return nil
}

var _ = Describe("MantleBackup controller", func() {
	var mgrUtil testutil.ManagerUtil
	var reconciler *MantleBackupReconciler
	var ns string
	var lastExpireQueuedBackups sync.Map

	ensureBackupNotSnapshotCaptured := func(ctx context.Context, backup *mantlev1.MantleBackup) {
		GinkgoHelper()
		Consistently(ctx, func(g Gomega, ctx context.Context) {
			namespacedName := types.NamespacedName{
				Namespace: backup.Namespace,
				Name:      backup.Name,
			}
			err := k8sClient.Get(ctx, namespacedName, backup)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(
				backup.IsSnapshotCaptured(),
			).To(BeFalse())
		}, "10s", "1s").Should(Succeed())
	}

	waitForHavingFinalizer := func(ctx context.Context, backup *mantlev1.MantleBackup) {
		EventuallyWithOffset(1, func(g Gomega, ctx context.Context) {
			namespacedName := types.NamespacedName{
				Namespace: backup.Namespace,
				Name:      backup.Name,
			}
			err := k8sClient.Get(ctx, namespacedName, backup)
			g.Expect(err).NotTo(HaveOccurred())

			g.Expect(controllerutil.ContainsFinalizer(backup, MantleBackupFinalizerName)).To(BeTrue(), "finalizer does not set yet")
		}).WithContext(ctx).Should(Succeed())
	}

	simulateExpire := func(ctx context.Context, backup *mantlev1.MantleBackup, offset time.Duration) time.Time {
		err := k8sClient.Get(ctx, types.NamespacedName{Name: backup.Name, Namespace: backup.Namespace}, backup)
		Expect(err).NotTo(HaveOccurred())

		// set the creation time to expire the backup after the offset from now
		expire, err := strfmt.ParseDuration(backup.Spec.Expire)
		Expect(err).NotTo(HaveOccurred())
		// trim nsec because kubernetes seems not to save nsec.
		now := time.Unix(time.Now().Unix(), 0).UTC()
		newCreatedAt := now.Add(-expire).Add(offset)
		backup.Status.CreatedAt = metav1.NewTime(newCreatedAt)
		err = k8sClient.Status().Update(ctx, backup)
		Expect(err).NotTo(HaveOccurred())

		return newCreatedAt
	}

	// sniffing the expire queue to check the expiration is deferred.
	setupExpireQueueSniffer := func() {
		origCh := reconciler.expireQueueCh
		newCh := make(chan event.GenericEvent)
		reconciler.expireQueueCh = newCh
		go func() {
			for event := range newCh {
				lastExpireQueuedBackups.Store(
					types.NamespacedName{
						Namespace: event.Object.GetNamespace(),
						Name:      event.Object.GetName(),
					},
					event.Object.DeepCopyObject())
				origCh <- event
			}
		}()
	}

	AfterEach(func() {
		mgrUtil.Stop()
	})

	Context("when the role is `standalone`", func() {
		BeforeEach(func() {
			mgrUtil = testutil.NewManagerUtil(context.Background(), cfg, scheme.Scheme)

			reconciler = NewMantleBackupReconciler(
				mgrUtil.GetManager().GetClient(),
				mgrUtil.GetManager().GetScheme(),
				resMgr.ClusterID,
				RoleStandalone,
				nil,
				nil,
				"dummy image",
				"",
				nil,
				nil,
				resource.MustParse("1Gi"),
				nil,
			)
			reconciler.ceph = testutil.NewFakeRBD()
			err := reconciler.SetupWithManager(mgrUtil.GetManager())
			Expect(err).NotTo(HaveOccurred())

			setupExpireQueueSniffer()

			mgrUtil.Start()
			time.Sleep(100 * time.Millisecond)

			ns = resMgr.CreateNamespace()
		})

		It("should fail when PVC UID does not match the stored UID", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			// check the PVC UID is stored in the MantleBackup
			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)
			Expect(backup.GetLabels()[labelLocalBackupTargetPVCUID]).To(Equal(string(pvc.GetUID())))

			// simulate the PVC UID mismatch
			backup.SetLabels(map[string]string{labelLocalBackupTargetPVCUID: string(uuid.NewUUID())})
			_, rr := reconciler.getSnapshotTarget(ctx, backup)
			_, err = rr.ToCtrlResult()
			Expect(err).To(HaveOccurred())
		})

		It("should attach the managed Ceph cluster ID label", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)
			Expect(backup.GetLabels()[domain.LabelClusterID]).To(Equal(resMgr.ClusterID))
		})

		It("should capture snapshot", func(ctx SpecContext) {
			pv, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			waitForHavingFinalizer(ctx, backup)
			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)

			pvcJS := backup.Status.PVCManifest
			Expect(pvcJS).NotTo(BeEmpty())
			pvcStored := corev1.PersistentVolumeClaim{}
			err = json.Unmarshal([]byte(pvcJS), &pvcStored)
			Expect(err).NotTo(HaveOccurred())
			Expect(pvcStored.Name).To(Equal(pvc.Name))
			Expect(pvcStored.Namespace).To(Equal(pvc.Namespace))

			pvJS := backup.Status.PVManifest
			Expect(pvJS).NotTo(BeEmpty())
			pvStored := corev1.PersistentVolume{}
			err = json.Unmarshal([]byte(pvJS), &pvStored)
			Expect(err).NotTo(HaveOccurred())
			Expect(pvStored.Name).To(Equal(pv.Name))

			snaps, err := reconciler.ceph.RBDSnapLs(resMgr.PoolName, pv.Spec.CSI.VolumeAttributes["imageName"])
			Expect(err).NotTo(HaveOccurred())
			Expect(snaps).To(HaveLen(1))
			snapID := backup.Status.SnapID
			Expect(snapID).To(Equal(&snaps[0].Id))

			err = k8sClient.Delete(ctx, backup)
			Expect(err).NotTo(HaveOccurred())

			testutil.CheckDeletedEventually[mantlev1.MantleBackup](ctx, k8sClient, backup.Name, backup.Namespace)
		})

		It("should observe the snapshot duration once per MantleBackup", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)

			metricLabels := map[string]string{
				"persistentvolumeclaim": pvc.Name,
				"resource_namespace":    pvc.Namespace,
			}
			Eventually(func() uint64 {
				return gatherMetric("mantle_backup_snapshot_duration_seconds", metricLabels).GetHistogram().GetSampleCount()
			}).Should(Equal(uint64(1)))

			// Provision the captured MantleBackup again, as a reconciliation from a stale cache does.
			target, result := reconciler.getSnapshotTarget(ctx, backup)
			Expect(result).To(BeNil())
			Eventually(func() *reconcile.Result {
				return reconciler.provisionRBDSnapshot(ctx, backup.DeepCopy(), target)
			}).Should(BeNil())

			Expect(gatherMetric("mantle_backup_snapshot_duration_seconds", metricLabels).GetHistogram().GetSampleCount()).To(Equal(uint64(1)))
		})

		It("exports the timestamps of the MantleBackup and removes them after the backup is deleted", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)

			metricLabels := map[string]string{
				"persistentvolumeclaim": pvc.GetName(),
				"resource_namespace":    ns,
			}
			Eventually(func(g Gomega) {
				v, ok := gatherGaugeValue("mantle_backup_last_snapshot_creation_timestamp_seconds", metricLabels)
				g.Expect(ok).To(BeTrue())
				g.Expect(v).To(Equal(float64(backup.Status.CreatedAt.Unix())))
				v, ok = gatherGaugeValue("mantle_backup_last_creation_timestamp_seconds", metricLabels)
				g.Expect(ok).To(BeTrue())
				g.Expect(v).To(Equal(float64(backup.CreationTimestamp.Unix())))
			}).WithContext(ctx).Should(Succeed())
			_, ok := gatherGaugeValue("mantle_backup_oldest_unsynced_creation_timestamp_seconds", metricLabels)
			Expect(ok).To(BeFalse())

			err = k8sClient.Delete(ctx, backup)
			Expect(err).NotTo(HaveOccurred())
			testutil.CheckDeletedEventually[mantlev1.MantleBackup](ctx, k8sClient, backup.Name, backup.Namespace)

			Eventually(func(g Gomega) {
				_, ok := gatherGaugeValue("mantle_backup_last_snapshot_creation_timestamp_seconds", metricLabels)
				g.Expect(ok).To(BeFalse())
				_, ok = gatherGaugeValue("mantle_backup_last_creation_timestamp_seconds", metricLabels)
				g.Expect(ok).To(BeFalse())
			}).WithContext(ctx).Should(Succeed())
		})

		It("should still have snapshot even if the PVC lost", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			waitForHavingFinalizer(ctx, backup)
			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)

			pvc.Status.Phase = corev1.ClaimLost // simulate lost PVC
			err = k8sClient.Status().Update(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)
		})

		DescribeTable("MantleBackup with correct expiration",
			func(ctx SpecContext, expire string) {
				_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
				Expect(err).NotTo(HaveOccurred())

				_, err = resMgr.CreateUniqueBackupFor(ctx, pvc, func(backup *mantlev1.MantleBackup) {
					backup.Spec.Expire = expire
				})
				Expect(err).NotTo(HaveOccurred())
			},
			Entry("min expire", "1d"),
			Entry("max expire", "15d"),
			Entry("complex expire", "1w2d3h4m5s"),
		)

		DescribeTable("MantleBackup with incorrect expiration",
			func(ctx SpecContext, expire string) {
				_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
				Expect(err).NotTo(HaveOccurred())

				_, err = resMgr.CreateUniqueBackupFor(ctx, pvc, func(backup *mantlev1.MantleBackup) {
					backup.Spec.Expire = expire
				})
				Expect(err).To(Or(
					MatchError(ContainSubstring("expire must be")),
					MatchError(ContainSubstring("body must be of type duration")),
				))
			},
			Entry("invalid short expire", "23h"),
			Entry("invalid long expire", "15d1s"),
			Entry("invalid duration", "foo"),
		)

		It("Should reject updating the expire field", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			expire, err := strfmt.ParseDuration(backup.Spec.Expire)
			Expect(err).NotTo(HaveOccurred())
			expire += time.Hour
			backup.Spec.Expire = expire.String()
			err = k8sClient.Update(ctx, backup)
			Expect(err).To(MatchError(ContainSubstring("spec.expire is immutable")))
		})

		It("Should reject setting transfer compression after creation", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			backup.Spec.TransferCompression = "zstd"
			err = k8sClient.Update(ctx, backup)
			Expect(err).To(MatchError(ContainSubstring("spec.transferCompression is immutable")))
		})

		DescribeTable("MantleBackup expiration",
			func(ctx SpecContext, offset time.Duration) {
				_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
				Expect(err).NotTo(HaveOccurred())

				backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
				Expect(err).NotTo(HaveOccurred())

				By("waiting for the backup's snapshot to be captured")
				resMgr.WaitForBackupSnapshotCaptured(ctx, backup)

				expectCreatedAt := backup.Status.CreatedAt.Time

				By("simulate backup expiration")
				newCreatedAt := simulateExpire(ctx, backup, offset)

				By("wait for the backup to be deleted")
				testutil.CheckDeletedEventually[mantlev1.MantleBackup](ctx, k8sClient, backup.Name, backup.Namespace)

				By("check the queued backup has the correct createdAt")
				// If expiration is deferred, the backup with the new createdAt is queued.
				// Otherwise, the backup is not queued after updating the createdAt, so the backup has the original createdAt.
				if offset > 0 {
					expectCreatedAt = newCreatedAt
				}
				v, ok := lastExpireQueuedBackups.Load(types.NamespacedName{Namespace: backup.Namespace, Name: backup.Name})
				Expect(ok).To(BeTrue())
				createdAt := v.(*mantlev1.MantleBackup).Status.CreatedAt.Time
				Expect(createdAt).To(BeTemporally("==", expectCreatedAt))
			},
			Entry("an already expired backup should be deleted immediately", -time.Hour),
			Entry("a near expiring backup should be deleted after expiration", 10*time.Second),
		)

		It("should delete the backup even if the PVC is deleted before expiry", func(ctx SpecContext) {
			pv, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for the backup's snapshot to be captured")
			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)

			By("deleting the PVC")
			resMgr.DeletePVC(ctx, pvc)

			By("simulate backup expiration")
			simulateExpire(ctx, backup, -time.Hour)

			By("wait for the backup to be deleted")
			testutil.CheckDeletedEventually[mantlev1.MantleBackup](ctx, k8sClient, backup.Name, backup.Namespace)

			By("check that the RBD snapshot is also removed")
			snaps, err := reconciler.ceph.RBDSnapLs(resMgr.PoolName, pv.Spec.CSI.VolumeAttributes["imageName"])
			Expect(err).NotTo(HaveOccurred())
			Expect(snaps).To(BeEmpty())
		})

		It("should retain the backup if it has the retain-if-expired annotation", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for the backup's snapshot to be captured")
			resMgr.WaitForBackupSnapshotCaptured(ctx, backup)

			By("simulate backup expiration")
			simulateExpire(ctx, backup, -time.Hour)

			By("checking the backup is not deleted")
			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.Name, Namespace: backup.Namespace}, backup)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should not capture snapshot if the PVC is the lost state from the beginning", func(ctx SpecContext) {
			pv, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())
			pv.Status.Phase = corev1.VolumeAvailable
			err = k8sClient.Status().Update(ctx, pv)
			Expect(err).NotTo(HaveOccurred())
			pvc.Status.Phase = corev1.ClaimLost
			err = k8sClient.Status().Update(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			ensureBackupNotSnapshotCaptured(ctx, backup)
		})

		It("should not capture snapshot if specified non-existent PVC name", func(ctx SpecContext) {
			var err error
			backup, err := resMgr.CreateUniqueBackupFor(ctx, &corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "non-existent-pvc",
					Namespace: ns,
				},
			})
			Expect(err).NotTo(HaveOccurred())

			ensureBackupNotSnapshotCaptured(ctx, backup)
		})

		It("should fail the resource creation the second time if the same MantleBackup is created twice", func(ctx SpecContext) {
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			err = k8sClient.Create(ctx, backup)
			Expect(err).To(HaveOccurred())
		})
	})

	Context("when the role is `primary`", func() {
		var mockCtrl *gomock.Controller
		var grpcClient *proto.MockMantleServiceClient
		proxySettings := &ProxySettings{
			HttpProxy:  "dummy http proxy",
			HttpsProxy: "dummy https proxy",
			NoProxy:    "no proxy",
		}

		BeforeEach(func() {
			mgrUtil = testutil.NewManagerUtil(context.Background(), cfg, scheme.Scheme)

			var t reporter
			mockCtrl = gomock.NewController(t)
			DeferCleanup(mockCtrl.Finish)
			grpcClient = proto.NewMockMantleServiceClient(mockCtrl)
			reconciler = NewMantleBackupReconciler(
				mgrUtil.GetManager().GetClient(),
				mgrUtil.GetManager().GetScheme(),
				resMgr.ClusterID,
				RolePrimary,
				&PrimarySettings{
					APIReader:                   mgrUtil.GetManager().GetAPIReader(),
					Client:                      grpcClient,
					ExportDataPVCSizeMultiplier: DefaultExportDataPVCSizeMultiplier,
					ExportDataStorageClass:      resMgr.StorageClassName,
				},
				nil,
				"dummy image",
				"dummy-secret-env",
				&ObjectStorageSettings{
					BucketName:      "",
					Endpoint:        "",
					CACertConfigMap: nil,
					CACertKey:       nil,
				},
				proxySettings,
				resource.MustParse("1Gi"),
				nil,
			)
			reconciler.ceph = testutil.NewFakeRBD()

			mockObjectStorage := objectstorage.NewMockBucket(mockCtrl)
			reconciler.objectStorageClient = mockObjectStorage

			err := reconciler.SetupWithManager(mgrUtil.GetManager())
			Expect(err).NotTo(HaveOccurred())
		})

		It("should be synced to remote", func(ctx SpecContext) {
			// CSATEST-1491
			setupExpireQueueSniffer()
			reconciler.primarySettings.ExportDataPVCAnnotations = map[string]string{
				"example.com/export-data": "enabled",
			}

			grpcClient.EXPECT().CreateOrUpdatePVC(gomock.Any(), &customMatcherHelper{
				// check if the PVC has the capacity equal to the fake RBD snapshot size
				matcher: func(x any) bool {
					req := x.(*proto.CreateOrUpdatePVCRequest)
					pvc := &corev1.PersistentVolumeClaim{}
					err := json.Unmarshal(req.GetPvc(), pvc)
					if err != nil {
						panic(err)
					}
					capacity, _ := pvc.Spec.Resources.Requests.Storage().AsInt64()

					return capacity == testutil.FakeRBDSnapshotSize
				},
				describe: fmt.Sprintf("CreateOrUpdatePVCRequest contains PVC with spec capacity %d", testutil.FakeRBDSnapshotSize),
			}).
				MinTimes(1).Return(
				&proto.CreateOrUpdatePVCResponse{
					Uid: "a7c9d5e2-4b8f-4e2a-9d3f-1b6a7c8e9f2b",
				}, nil)
			secondaryBackups := []*mantlev1.MantleBackup{}
			grpcClient.EXPECT().CreateMantleBackup(gomock.Any(), gomock.Any()).
				MinTimes(1).
				DoAndReturn(
					func(
						ctx context.Context,
						req *proto.CreateMantleBackupRequest,
						opts ...grpc.CallOption,
					) (*proto.CreateMantleBackupResponse, error) {
						var secondaryBackup mantlev1.MantleBackup
						err := json.Unmarshal(req.GetMantleBackup(), &secondaryBackup)
						if err != nil {
							panic(err)
						}
						secondaryBackups = append(secondaryBackups, &secondaryBackup)

						return &proto.CreateMantleBackupResponse{}, nil
					})
			grpcClient.EXPECT().ListMantleBackup(gomock.Any(), gomock.Any()).
				MinTimes(1).
				DoAndReturn(
					func(
						ctx context.Context,
						req *proto.ListMantleBackupRequest,
						opts ...grpc.CallOption,
					) (*proto.ListMantleBackupResponse, error) {
						data, err := json.Marshal(secondaryBackups)
						if err != nil {
							panic(err)
						}

						return &proto.ListMantleBackupResponse{
							MantleBackupList: data,
						}, nil
					})
			grpcClient.EXPECT().SetSynchronizing(gomock.Any(), gomock.Any()).
				MinTimes(1).
				DoAndReturn(
					func(
						ctx context.Context,
						req *proto.SetSynchronizingRequest,
						opts ...grpc.CallOption,
					) (*proto.SetSynchronizingResponse, error) {
						return &proto.SetSynchronizingResponse{}, nil
					})

			// Manager should be started after the mock is set up to avoid race condition.
			mgrUtil.Start()
			time.Sleep(100 * time.Millisecond)

			ns = resMgr.CreateNamespace()

			pv, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())

			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			var jobExport batchv1.Job
			Eventually(func(g Gomega, ctx context.Context) {
				err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
				g.Expect(err).NotTo(HaveOccurred())

				pvcJS := backup.Status.PVCManifest
				g.Expect(pvcJS).NotTo(BeEmpty())
				pvcStored := corev1.PersistentVolumeClaim{}
				err = json.Unmarshal([]byte(pvcJS), &pvcStored)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pvcStored.Name).To(Equal(pvc.Name))
				g.Expect(pvcStored.Namespace).To(Equal(pvc.Namespace))

				pvJS := backup.Status.PVManifest
				g.Expect(pvJS).NotTo(BeEmpty())
				pvStored := corev1.PersistentVolume{}
				err = json.Unmarshal([]byte(pvJS), &pvStored)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pvStored.Name).To(Equal(pv.Name))

				snaps, err := reconciler.ceph.RBDSnapLs(resMgr.PoolName, pv.Spec.CSI.VolumeAttributes["imageName"])
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(snaps).To(HaveLen(1))
				snapID := backup.Status.SnapID
				g.Expect(snapID).To(Equal(&snaps[0].Id))

				// Make sure export() correctly annotates the MantleBackup resource.
				syncMode, ok := backup.GetAnnotations()[annotSyncMode]
				g.Expect(ok).To(BeTrue())
				g.Expect(syncMode).To(Equal(syncModeFull))

				// Make sure export() creates a PVC for exported data
				var pvcExport corev1.PersistentVolumeClaim
				err = k8sClient.Get(
					ctx,
					types.NamespacedName{
						Name:      MakeExportDataPVCName(backup, 0),
						Namespace: resMgr.ClusterID,
					},
					&pvcExport,
				)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pvcExport.GetLabels()["app.kubernetes.io/name"]).To(Equal(labelAppNameValue))
				g.Expect(pvcExport.GetLabels()["app.kubernetes.io/component"]).To(Equal(labelComponentExportData))
				g.Expect(pvcExport.GetAnnotations()).To(HaveKeyWithValue("example.com/export-data", "enabled"))
				g.Expect(pvcExport.Spec.AccessModes[0]).To(Equal(corev1.ReadWriteOnce))
				g.Expect(*pvcExport.Spec.StorageClassName).To(Equal(resMgr.StorageClassName))
				g.Expect(pvcExport.Spec.Resources.Requests.Storage().String()).To(Equal("2Gi")) // transferPartSize * 2

				// Make sure export() creates a Job to export data.
				err = k8sClient.Get(
					ctx,
					types.NamespacedName{
						Name:      MakeExportJobName(backup, 0),
						Namespace: resMgr.ClusterID,
					},
					&jobExport,
				)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(jobExport.GetLabels()["app.kubernetes.io/name"]).To(Equal(labelAppNameValue))
				g.Expect(jobExport.GetLabels()["app.kubernetes.io/component"]).To(Equal(labelComponentExportJob))
				g.Expect(*jobExport.Spec.BackoffLimit).To(Equal(int32(65535)))
				g.Expect(jobExport.Spec.PodReplacementPolicy).To(Equal(new(batchv1.Failed)))
				g.Expect(*jobExport.Spec.Template.Spec.SecurityContext.FSGroup).To(Equal(nonRootFSGroup))
				g.Expect(*jobExport.Spec.Template.Spec.SecurityContext.RunAsUser).To(Equal(nonRootUserID))
				g.Expect(*jobExport.Spec.Template.Spec.SecurityContext.RunAsGroup).To(Equal(nonRootGroupID))
				g.Expect(*jobExport.Spec.Template.Spec.SecurityContext.RunAsNonRoot).To(BeTrue())

				// Make sure FROM_SNAP_NAME is empty because we're performing a full backup.
				isFromSnapNameFound := false
				for _, evar := range jobExport.Spec.Template.Spec.Containers[0].Env {
					if evar.Name == "FROM_SNAP_NAME" {
						g.Expect(evar.Value).To(Equal(""))
						isFromSnapNameFound = true
					}
				}
				g.Expect(isFromSnapNameFound).To(BeTrue())
			}).WithContext(ctx).Should(Succeed())

			metricLabels := map[string]string{"persistentvolumeclaim": pvc.GetName(), "resource_namespace": ns}
			expectOldestUnsyncedCreation := func(want *mantlev1.MantleBackup) {
				GinkgoHelper()
				Eventually(func(g Gomega) {
					v, ok := gatherGaugeValue("mantle_backup_oldest_unsynced_creation_timestamp_seconds", metricLabels)
					g.Expect(ok).To(BeTrue())
					g.Expect(v).To(Equal(float64(want.CreationTimestamp.Unix())))
				}).WithContext(ctx).Should(Succeed())
			}
			expectOldestUnsyncedCreation(backup)

			// Make sure an upload Jobs has not yet been created.
			Consistently(ctx, func(g Gomega) error {
				var jobUpload batchv1.Job
				err = k8sClient.Get(
					ctx,
					types.NamespacedName{
						Name:      MakeUploadJobName(backup, 0),
						Namespace: resMgr.ClusterID,
					},
					&jobUpload,
				)
				g.Expect(aerrors.IsNotFound(err)).To(BeTrue())

				return nil
			}, "1s").Should(Succeed())

			// Make the export Job completed to proceed the reconciliation for backup.
			completeJob(ctx, jobExport.GetNamespace(), jobExport.GetName())

			// The snapshot size is 5GiB and transferPartSize is 1GiB. So the number of parts is 5.
			for i := 1; i < 5; i++ {
				var job batchv1.Job
				Eventually(func(g Gomega, ctx SpecContext) error {
					return k8sClient.Get(
						ctx,
						types.NamespacedName{
							Name:      MakeExportJobName(backup, i),
							Namespace: resMgr.ClusterID,
						},
						&job,
					)
				}).WithContext(ctx).Should(Succeed())
				completeJob(ctx, job.GetNamespace(), job.GetName())
			}

			// Make sure the upload Job is created
			Eventually(func(g Gomega, ctx context.Context) {
				var jobUpload batchv1.Job
				err = k8sClient.Get(
					ctx,
					types.NamespacedName{
						Name:      MakeUploadJobName(backup, 0),
						Namespace: resMgr.ClusterID,
					},
					&jobUpload,
				)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(jobUpload.GetLabels()["app.kubernetes.io/name"]).To(Equal("mantle"))
				g.Expect(jobUpload.GetLabels()["app.kubernetes.io/component"]).To(Equal("upload-job"))
				g.Expect(*jobUpload.Spec.BackoffLimit).To(Equal(int32(65535)))
				g.Expect(*jobUpload.Spec.Template.Spec.SecurityContext.FSGroup).To(Equal(nonRootFSGroup))
				g.Expect(*jobUpload.Spec.Template.Spec.SecurityContext.RunAsUser).To(Equal(nonRootUserID))
				g.Expect(*jobUpload.Spec.Template.Spec.SecurityContext.RunAsGroup).To(Equal(nonRootGroupID))
				g.Expect(*jobUpload.Spec.Template.Spec.SecurityContext.RunAsNonRoot).To(BeTrue())

				// Make sure HTTP_PROXY, HTTPS_PROXY, and NO_PROXY environment variables are correctly set.
				httpProxy, err := getEnvValue(jobUpload.Spec.Template.Spec.Containers[0].Env, "HTTP_PROXY")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(httpProxy).To(Equal(proxySettings.HttpProxy))
				httpsProxy, err := getEnvValue(jobUpload.Spec.Template.Spec.Containers[0].Env, "HTTPS_PROXY")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(httpsProxy).To(Equal(proxySettings.HttpsProxy))
				noProxy, err := getEnvValue(jobUpload.Spec.Template.Spec.Containers[0].Env, "NO_PROXY")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(noProxy).To(Equal(proxySettings.NoProxy))
			}).WithContext(ctx).Should(Succeed())

			// Make the all existing MantleBackups in the primary Mantle
			// SyncedToRemote=True.
			err = updateStatus(ctx, k8sClient, backup, func() error {
				meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
					Type:   mantlev1.BackupConditionSyncedToRemote,
					Status: metav1.ConditionTrue,
					Reason: mantlev1.ConditionReasonSnapshotCapturedNoProblem,
				})

				return nil
			})
			Expect(err).NotTo(HaveOccurred())

			// Make the all existing MantleBackups in the (mocked) secondary Mantle
			// SnapshotCaptured=True.
			for _, backup := range secondaryBackups {
				meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
					Type:   mantlev1.BackupConditionSnapshotCaptured,
					Status: metav1.ConditionTrue,
					Reason: mantlev1.ConditionReasonSnapshotCapturedNoProblem,
				})
			}

			// Create another MantleBackup (backup2) to make sure it should become a incremental backup.
			backup2, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			Eventually(func(g Gomega, ctx context.Context) {
				err = k8sClient.Get(ctx, types.NamespacedName{Name: backup2.GetName(), Namespace: backup2.GetNamespace()}, backup2)
				g.Expect(err).NotTo(HaveOccurred())

				// Make sure backup2 is an incremental backup.
				syncMode2, ok := backup2.GetAnnotations()[annotSyncMode]
				g.Expect(ok).To(BeTrue())
				g.Expect(syncMode2).To(Equal(syncModeIncremental))
				err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
				g.Expect(err).NotTo(HaveOccurred())
				diffTo, ok := backup.GetAnnotations()[annotDiffTo]
				g.Expect(ok).To(BeTrue())
				g.Expect(diffTo).To(Equal(backup2.GetName()))

				// Make sure export() creates a Job to export data for backup2.
				var jobExport2 batchv1.Job
				err = k8sClient.Get(
					ctx,
					types.NamespacedName{
						Name:      MakeExportJobName(backup2, 0),
						Namespace: resMgr.ClusterID,
					},
					&jobExport2,
				)
				g.Expect(err).NotTo(HaveOccurred())

				// Make sure FROM_SNAP_NAME is filled correctly because we're performing an incremental backup.
				isFromSnapNameFound := false
				for _, evar := range jobExport2.Spec.Template.Spec.Containers[0].Env {
					if evar.Name == "FROM_SNAP_NAME" {
						g.Expect(evar.Value).To(Equal(backup.GetName()))
						isFromSnapNameFound = true
					}
				}
				g.Expect(isFromSnapNameFound).To(BeTrue())
			}).WithContext(ctx).Should(Succeed())

			// backup is synced, so the oldest unsynced one moves to backup2.
			expectOldestUnsyncedCreation(backup2)

			err = k8sClient.Delete(ctx, backup)
			Expect(err).NotTo(HaveOccurred())
			err = k8sClient.Delete(ctx, backup2)
			Expect(err).NotTo(HaveOccurred())

			testutil.CheckDeletedEventually[mantlev1.MantleBackup](ctx, k8sClient, backup.Name, backup.Namespace)
		})

		DescribeTable("should export the duration histogram even if no MantleBackup exists",
			func(ctx SpecContext, name string) {
				// SetupWithManager (called in BeforeEach) pre-registers the metric with empty
				// labels. Verify it is exported without any MantleBackup existing.
				mgrUtil.Start()

				Expect(gatherMetric(name, map[string]string{
					"persistentvolumeclaim": "",
					"resource_namespace":    "",
				})).NotTo(BeNil())
			},
			Entry("mantle_backup_sync_duration_seconds", "mantle_backup_sync_duration_seconds"),
			Entry("mantle_backup_snapshot_duration_seconds", "mantle_backup_snapshot_duration_seconds"),
		)

	})
})

var _ = Describe("searchDiffOriginMantleBackup", func() {
	testMantleBackup := newMantleBackup("test0", "test-ns", nil, nil, false,
		5, metav1.ConditionTrue, metav1.ConditionFalse)

	basePrimaryBackups := []mantlev1.MantleBackup{
		*newMantleBackup("test1", "test-ns", nil, nil, false,
			1, metav1.ConditionTrue, metav1.ConditionTrue),
		*newMantleBackup("test2", "test-ns", nil, nil, false,
			6, metav1.ConditionTrue, metav1.ConditionFalse),
		*newMantleBackup("test3", "test-ns", nil, nil, false,
			3, metav1.ConditionTrue, metav1.ConditionTrue),
		*newMantleBackup("test4", "test-ns", nil, nil, false,
			4, metav1.ConditionTrue, metav1.ConditionTrue),
	}
	// Note that slices.Clone() does the shallow copy.
	// ref. https://pkg.go.dev/slices#Clone
	primaryBackupsWithBlankCondition := slices.Clone(basePrimaryBackups)
	primaryBackupsWithBlankCondition[2] = *basePrimaryBackups[2].DeepCopy()
	meta.RemoveStatusCondition(&primaryBackupsWithBlankCondition[2].Status.Conditions, mantlev1.BackupConditionSnapshotCaptured)
	primaryBackupsWithDeletionTimestamp := slices.Clone(basePrimaryBackups)
	primaryBackupsWithDeletionTimestamp[2] = *basePrimaryBackups[2].DeepCopy()
	now := metav1.Now()
	primaryBackupsWithDeletionTimestamp[2].SetDeletionTimestamp(&now)

	testSecondaryMantleBackups := map[string]*mantlev1.MantleBackup{
		"test1": basePrimaryBackups[0].DeepCopy(),
		// "test2" cannot exist on the secondary cluster
		// because it has a higher snapID than "test0".
		"test3": basePrimaryBackups[2].DeepCopy(),
		// "test4" is intentionally omitted.
	}

	DescribeTable("Search for the MantleBackup which is used for the diff origin",
		func(backup *mantlev1.MantleBackup,
			primaryBackups []mantlev1.MantleBackup,
			secondaryBackupMap map[string]*mantlev1.MantleBackup,
			shouldFindBackup bool,
			expectedBackupName string) {
			foundBackup := searchForDiffOriginMantleBackup(backup, primaryBackups, secondaryBackupMap)
			if shouldFindBackup {
				Expect(foundBackup).NotTo(BeNil())
				Expect(foundBackup.GetName()).To(Equal(expectedBackupName))
			} else {
				Expect(foundBackup).To(BeNil())
			}
		},
		Entry("should return nil when no MantleBackup found on the secondary cluster",
			testMantleBackup, basePrimaryBackups, make(map[string]*mantlev1.MantleBackup),
			false, ""),
		Entry("should find the correct MantleBackup",
			testMantleBackup, basePrimaryBackups, testSecondaryMantleBackups,
			true, "test3"),
		Entry("should skip the not-ready MantleBackup",
			testMantleBackup, primaryBackupsWithBlankCondition, testSecondaryMantleBackups,
			true, "test1"),
		Entry("should skip the MantleBackup with the deletion timestamp",
			testMantleBackup, primaryBackupsWithDeletionTimestamp, testSecondaryMantleBackups,
			true, "test1"),
	)
})

type reporter struct{}

func (g reporter) Errorf(format string, args ...any) {
	Fail(fmt.Sprintf(format, args...))
}

func (g reporter) Fatalf(format string, args ...any) {
	Fail(fmt.Sprintf(format, args...))
}

func newMantleBackup(
	name string,
	namespace string,
	annotations map[string]string,
	labels map[string]string,
	withDelTimestamp bool,
	snapID int,
	snapshotCaptured metav1.ConditionStatus,
	syncedToRemote metav1.ConditionStatus,
) *mantlev1.MantleBackup {
	newMB := &mantlev1.MantleBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   namespace,
			Annotations: annotations,
			Labels:      labels,
		},
		Status: mantlev1.MantleBackupStatus{
			SnapID: &snapID,
		},
	}
	if withDelTimestamp {
		now := metav1.Now()
		newMB.SetDeletionTimestamp(&now)
	}
	meta.SetStatusCondition(&newMB.Status.Conditions, metav1.Condition{
		Type:   mantlev1.BackupConditionSnapshotCaptured,
		Status: snapshotCaptured,
	})
	meta.SetStatusCondition(&newMB.Status.Conditions, metav1.Condition{
		Type:   mantlev1.BackupConditionSyncedToRemote,
		Status: syncedToRemote,
	})

	return newMB
}

// createMantleBackupInClient creates backup in ctrlClient. If backup already has a
// DeletionTimestamp set, it additionally simulates deletion (adding a finalizer, then
// deleting), since Create silently clears any DeletionTimestamp given to it.
func createMantleBackupInClient(ctrlClient client.Client, backup *mantlev1.MantleBackup) {
	GinkgoHelper()
	shouldBeDeleted := !backup.DeletionTimestamp.IsZero()
	Expect(ctrlClient.Create(context.Background(), backup)).To(Succeed())
	if shouldBeDeleted {
		Expect(controllerutil.AddFinalizer(backup, MantleBackupFinalizerName)).To(BeTrue())
		Expect(ctrlClient.Update(context.Background(), backup)).To(Succeed())
		Expect(ctrlClient.Delete(context.Background(), backup)).To(Succeed())
	}
}

// highPriorityLabels returns labels for a MantleBackup with backup-priority=high in
// testManagedCephClusterID, with overrides applied on top.
func highPriorityLabels(overrides map[string]string) map[string]string {
	l := map[string]string{
		LabelBackupPriority:   labelBackupPriorityHigh,
		domain.LabelClusterID: testManagedCephClusterID,
	}
	maps.Copy(l, overrides)

	return l
}

// withUID sets uid to backup and returns it, so that resources derived from the UID,
// such as export data PVCs, differ between MantleBackups.
func withUID(backup *mantlev1.MantleBackup, uid string) *mantlev1.MantleBackup {
	backup.SetUID(types.UID(uid))

	return backup
}

// createExportDataPVCInClient creates the export data PVC of part 0 belonging to the
// MantleBackup with backupUID in ctrlClient.
func createExportDataPVCInClient(ctrlClient client.Client, backupUID string) {
	GinkgoHelper()
	var owner mantlev1.MantleBackup
	owner.SetUID(types.UID(backupUID))

	var pvc corev1.PersistentVolumeClaim
	pvc.SetName(MakeExportDataPVCName(&owner, 0))
	pvc.SetNamespace(testManagedCephClusterID)
	pvc.SetLabels(map[string]string{
		"app.kubernetes.io/name":      labelAppNameValue,
		"app.kubernetes.io/component": labelComponentExportData,
	})
	Expect(ctrlClient.Create(context.Background(), &pvc)).To(Succeed())
}

var _ = Describe("listHigherPriorityBackups", func() {
	doTest := func(others []*mantlev1.MantleBackup, wantNames []string) {
		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()
		for _, other := range others {
			createMantleBackupInClient(ctrlClient, other)
		}

		mbr := NewMantleBackupReconciler(ctrlClient,
			ctrlClient.Scheme(), testManagedCephClusterID, RolePrimary, nil, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)

		backups, err := mbr.listHigherPriorityBackups(context.Background())
		Expect(err).NotTo(HaveOccurred())

		names := make([]string, 0, len(backups))
		for _, b := range backups {
			names = append(names, b.GetName())
		}
		Expect(names).To(Equal(wantNames))
	}

	DescribeTable("lists the high priority MantleBackups", doTest,
		Entry("no high priority MantleBackup exists",
			[]*mantlev1.MantleBackup{},
			[]string{},
		),
		Entry("finds a high priority MantleBackup regardless of its namespace",
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionTrue, metav1.ConditionFalse),
			},
			[]string{"high1"},
		),
		Entry("excludes a high priority MantleBackup from a different managed Ceph cluster",
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil,
					highPriorityLabels(map[string]string{domain.LabelClusterID: "another-cluster"}), false, 1,
					metav1.ConditionTrue, metav1.ConditionFalse),
			},
			[]string{},
		),
		Entry("excludes a high priority MantleBackup that is being deleted",
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), true, 1,
					metav1.ConditionTrue, metav1.ConditionFalse),
			},
			[]string{},
		),
	)
})

var _ = Describe("shouldWaitForHigherPriorityBackup", func() {
	doTest := func(
		target *mantlev1.MantleBackup,
		others []*mantlev1.MantleBackup,
		exportDataPVCOwnerUIDs []string,
		wantWait bool,
	) {
		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()
		for _, other := range others {
			createMantleBackupInClient(ctrlClient, other)
		}
		for _, uid := range exportDataPVCOwnerUIDs {
			createExportDataPVCInClient(ctrlClient, uid)
		}

		mbr := NewMantleBackupReconciler(ctrlClient,
			ctrlClient.Scheme(), testManagedCephClusterID, RolePrimary, nil, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)

		wait, err := mbr.shouldWaitForHigherPriorityBackup(context.Background(), target)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(wantWait))
	}

	// Which MantleBackups count as higher priority is tested in listHigherPriorityBackups and
	// isHighPriority; these entries focus on how shouldWaitForHigherPriorityBackup composes
	// them.
	DescribeTable("decides whether a MantleBackup should wait for higher priority ones", doTest,
		Entry("the target itself has the priority label: never waits",
			newMantleBackup("target", "target-ns", nil,
				map[string]string{LabelBackupPriority: labelBackupPriorityHigh}, false, 1,
				metav1.ConditionTrue, metav1.ConditionFalse),
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionTrue, metav1.ConditionFalse),
			},
			nil,
			false,
		),
		Entry("waits for a higher priority MantleBackup that has not synced yet",
			newMantleBackup("target", "target-ns", nil, nil, false, 1,
				metav1.ConditionTrue, metav1.ConditionFalse),
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionTrue, metav1.ConditionFalse),
			},
			nil,
			true,
		),
		Entry("does not wait while holding an export data PVC because it must be released first",
			withUID(newMantleBackup("target", "target-ns", nil, nil, false, 1,
				metav1.ConditionTrue, metav1.ConditionFalse), "target-uid"),
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionTrue, metav1.ConditionFalse),
			},
			[]string{"target-uid"},
			false,
		),
		Entry("waits while another MantleBackup holds an export data PVC",
			withUID(newMantleBackup("target", "target-ns", nil, nil, false, 1,
				metav1.ConditionTrue, metav1.ConditionFalse), "target-uid"),
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionTrue, metav1.ConditionFalse),
			},
			[]string{"other-uid"},
			true,
		),
		Entry("does not wait for an unsynced high priority MantleBackup that targets the same "+
			"PVC: exempt",
			newMantleBackup("target", "target-ns", nil,
				map[string]string{labelLocalBackupTargetPVCUID: "shared-pvc-uid"}, false, 1,
				metav1.ConditionTrue, metav1.ConditionFalse),
			[]*mantlev1.MantleBackup{
				newMantleBackup("same-pvc-high", "other-ns", nil,
					map[string]string{labelLocalBackupTargetPVCUID: "shared-pvc-uid", LabelBackupPriority: labelBackupPriorityHigh, domain.LabelClusterID: testManagedCephClusterID},
					false, 1, metav1.ConditionTrue, metav1.ConditionFalse),
			},
			nil,
			false,
		),
		Entry("the same-PVC exemption takes priority even when an unrelated unsynced high "+
			"priority MantleBackup also exists",
			newMantleBackup("target", "target-ns", nil,
				map[string]string{labelLocalBackupTargetPVCUID: "shared-pvc-uid"}, false, 1,
				metav1.ConditionTrue, metav1.ConditionFalse),
			[]*mantlev1.MantleBackup{
				newMantleBackup("same-pvc-high", "other-ns", nil,
					map[string]string{labelLocalBackupTargetPVCUID: "shared-pvc-uid", LabelBackupPriority: labelBackupPriorityHigh, domain.LabelClusterID: testManagedCephClusterID},
					false, 1, metav1.ConditionTrue, metav1.ConditionFalse),
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionTrue, metav1.ConditionFalse),
			},
			nil,
			false,
		),
		Entry("does not wait once the higher priority MantleBackup has synced",
			newMantleBackup("target", "target-ns", nil, nil, false, 1,
				metav1.ConditionTrue, metav1.ConditionFalse),
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionTrue, metav1.ConditionTrue),
			},
			nil,
			false,
		),
	)
})

var _ = Describe("shouldWaitForHigherPriorityImport", func() {
	doTest := func(target *mantlev1.MantleBackup, others []*mantlev1.MantleBackup, wantWait bool) {
		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()
		for _, other := range others {
			createMantleBackupInClient(ctrlClient, other)
		}

		mbr := NewMantleBackupReconciler(ctrlClient,
			ctrlClient.Scheme(), testManagedCephClusterID, RoleSecondary, nil, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)

		wait, err := mbr.shouldWaitForHigherPriorityImport(context.Background(), target)
		Expect(err).NotTo(HaveOccurred())
		Expect(wait).To(Equal(wantWait))
	}

	// shouldWaitForHigherPriorityImport has the same logic as
	// shouldWaitForHigherPriorityBackup, so these entries mirror its test cases, just
	// checking SnapshotCaptured instead of SyncedToRemote, since SyncedToRemote is
	// only ever set on the primary.
	DescribeTable("decides whether a MantleBackup should wait for higher priority imports", doTest,
		Entry("the target itself has the priority label: never waits",
			newMantleBackup("target", "target-ns", nil,
				map[string]string{LabelBackupPriority: labelBackupPriorityHigh}, false, 1,
				metav1.ConditionFalse, metav1.ConditionUnknown),
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionFalse, metav1.ConditionUnknown),
			},
			false,
		),
		Entry("waits for a higher priority MantleBackup that has not finished importing yet",
			newMantleBackup("target", "target-ns", nil, nil, false, 1,
				metav1.ConditionFalse, metav1.ConditionUnknown),
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionFalse, metav1.ConditionUnknown),
			},
			true,
		),
		Entry("does not wait for an unimported high priority MantleBackup that targets the "+
			"same PVC: exempt",
			newMantleBackup("target", "target-ns", nil,
				map[string]string{labelLocalBackupTargetPVCUID: "shared-pvc-uid"}, false, 1,
				metav1.ConditionFalse, metav1.ConditionUnknown),
			[]*mantlev1.MantleBackup{
				newMantleBackup("same-pvc-high", "other-ns", nil,
					map[string]string{labelLocalBackupTargetPVCUID: "shared-pvc-uid", LabelBackupPriority: labelBackupPriorityHigh, domain.LabelClusterID: testManagedCephClusterID},
					false, 1, metav1.ConditionFalse, metav1.ConditionUnknown),
			},
			false,
		),
		Entry("the same-PVC exemption takes priority even when an unrelated unimported high "+
			"priority MantleBackup also exists",
			newMantleBackup("target", "target-ns", nil,
				map[string]string{labelLocalBackupTargetPVCUID: "shared-pvc-uid"}, false, 1,
				metav1.ConditionFalse, metav1.ConditionUnknown),
			[]*mantlev1.MantleBackup{
				newMantleBackup("same-pvc-high", "other-ns", nil,
					map[string]string{labelLocalBackupTargetPVCUID: "shared-pvc-uid", LabelBackupPriority: labelBackupPriorityHigh, domain.LabelClusterID: testManagedCephClusterID},
					false, 1, metav1.ConditionFalse, metav1.ConditionUnknown),
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionFalse, metav1.ConditionUnknown),
			},
			false,
		),
		Entry("does not wait once the higher priority MantleBackup has finished importing",
			newMantleBackup("target", "target-ns", nil, nil, false, 1,
				metav1.ConditionFalse, metav1.ConditionUnknown),
			[]*mantlev1.MantleBackup{
				newMantleBackup("high1", "other-ns", nil, highPriorityLabels(nil), false, 1,
					metav1.ConditionTrue, metav1.ConditionUnknown),
			},
			false,
		),
	)
})

var _ = Describe("replicateManifests", func() {
	doTest := func(backupLabels map[string]string, wantPriorityLabelPresent bool, wantPriorityLabelValue string) {
		var t reporter
		mockCtrl := gomock.NewController(t)
		defer mockCtrl.Finish()
		grpcClient := proto.NewMockMantleServiceClient(mockCtrl)

		testNamespace := "test-ns"
		testPVCUID := "11111111-1111-1111-1111-111111111111"

		pvc := corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-pvc",
				Namespace: testNamespace,
				UID:       types.UID(testPVCUID),
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceStorage: resource.MustParse("1Gi"),
					},
				},
			},
		}
		pvcManifest, err := json.Marshal(pvc)
		Expect(err).NotTo(HaveOccurred())

		snapID := 1
		var snapSize int64 = 1 << 30
		backup := &mantlev1.MantleBackup{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-backup",
				Namespace: testNamespace,
				Labels:    backupLabels,
			},
			Status: mantlev1.MantleBackupStatus{
				PVCManifest: string(pvcManifest),
				SnapID:      &snapID,
				SnapSize:    &snapSize,
			},
		}

		ctrlClient := fake.NewClientBuilder().
			WithScheme(scheme.Scheme).
			WithIndex(&mantlev1.MantleBackup{}, backupPVCUIDIndex, backupPVCUIDIndexValues).
			Build()

		grpcClient.EXPECT().CreateOrUpdatePVC(gomock.Any(), gomock.Any()).Times(1).
			Return(&proto.CreateOrUpdatePVCResponse{Uid: testPVCUID}, nil)

		var sentBackup mantlev1.MantleBackup
		grpcClient.EXPECT().CreateMantleBackup(gomock.Any(), gomock.Any()).Times(1).
			DoAndReturn(func(
				ctx context.Context,
				req *proto.CreateMantleBackupRequest,
				opts ...grpc.CallOption,
			) (*proto.CreateMantleBackupResponse, error) {
				Expect(json.Unmarshal(req.GetMantleBackup(), &sentBackup)).To(Succeed())

				return &proto.CreateMantleBackupResponse{}, nil
			})

		mbr := NewMantleBackupReconciler(ctrlClient, ctrlClient.Scheme(), "test-cluster", RolePrimary,
			&PrimarySettings{Client: grpcClient}, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)

		result := mbr.replicateManifests(context.Background(), backup)
		_, err = result.ToCtrlResult()
		Expect(err).NotTo(HaveOccurred())

		value, ok := sentBackup.GetLabels()[LabelBackupPriority]
		Expect(ok).To(Equal(wantPriorityLabelPresent))
		if wantPriorityLabelPresent {
			Expect(value).To(Equal(wantPriorityLabelValue))
		}
	}

	DescribeTable("propagates the backup priority label to the secondary MantleBackup", doTest,
		Entry("the primary MantleBackup has the priority label",
			map[string]string{LabelBackupPriority: labelBackupPriorityHigh}, true, labelBackupPriorityHigh),
		Entry("the primary MantleBackup does not have the priority label",
			map[string]string{}, false, ""),
	)
})

var _ = Describe("updateBackupTimestampMetrics", func() {
	const (
		lastCreationMetric           = "mantle_backup_last_creation_timestamp_seconds"
		lastSnapshotMetric           = "mantle_backup_last_snapshot_creation_timestamp_seconds"
		oldestUnsyncedCreationMetric = "mantle_backup_oldest_unsynced_creation_timestamp_seconds"
		pvcName                      = "pvc"
		pvcUID                       = "pvc-uid"
	)
	baseTime := time.Unix(1700000000, 0)
	// Differs from the creation time, so that the tests tell which time a gauge uses.
	const snapshotDelay = 10 * time.Minute
	creationTime := func(hours int) time.Time {
		return baseTime.Add(time.Duration(hours) * time.Hour)
	}
	snapshotTime := func(hours int) time.Time {
		return creationTime(hours).Add(snapshotDelay)
	}

	var (
		namespace    string
		metricLabels map[string]string
		ctrlClient   client.Client
	)
	BeforeEach(func() {
		namespace = "ns-" + string(uuid.NewUUID())
		metricLabels = map[string]string{"persistentvolumeclaim": pvcName, "resource_namespace": namespace}
		ctrlClient = fake.NewClientBuilder().
			WithScheme(scheme.Scheme).
			WithIndex(&mantlev1.MantleBackup{}, backupPVCUIDIndex, backupPVCUIDIndexValues).
			Build()
		// The metrics are registered globally, so drop the series a test leaves behind.
		DeferCleanup(func() {
			metrics.BackupLastCreationTimestampSeconds.Delete(metricLabels)
			metrics.BackupLastSnapshotCreationTimestampSeconds.Delete(metricLabels)
			metrics.BackupOldestUnsyncedCreationTimestampSeconds.Delete(metricLabels)
		})
	})

	type backupSpec struct {
		hoursAfterBase int
		captured       bool
		synced         bool
		fromSecondary  bool
		deleting       bool
		otherPVC       bool
	}

	createBackup := func(i int, spec backupSpec) *mantlev1.MantleBackup {
		GinkgoHelper()
		var annotations map[string]string
		if spec.fromSecondary {
			annotations = map[string]string{domain.AnnotRemoteUID: "remote-uid"}
		}
		uid := pvcUID
		if spec.otherPVC {
			uid = "other-pvc-uid"
		}
		captured, synced := metav1.ConditionFalse, metav1.ConditionFalse
		if spec.captured {
			captured = metav1.ConditionTrue
		}
		if spec.synced {
			synced = metav1.ConditionTrue
		}
		b := newMantleBackup(fmt.Sprintf("mb%d", i), namespace, annotations,
			map[string]string{labelLocalBackupTargetPVCUID: uid}, spec.deleting, i, captured, synced)
		b.Spec.PVC = pvcName
		b.CreationTimestamp = metav1.NewTime(creationTime(spec.hoursAfterBase))
		if spec.captured {
			b.Status.CreatedAt = metav1.NewTime(snapshotTime(spec.hoursAfterBase))
		}
		createMantleBackupInClient(ctrlClient, b)

		return b
	}

	createPVC := func(uid string) {
		GinkgoHelper()
		Expect(ctrlClient.Create(context.Background(), &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: namespace, UID: types.UID(uid)},
		})).To(Succeed())
	}

	update := func(role string, backup *mantlev1.MantleBackup) {
		mbr := NewMantleBackupReconciler(ctrlClient,
			ctrlClient.Scheme(), testManagedCephClusterID, role, nil, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)
		mbr.updateBackupTimestampMetrics(context.Background(), backup)
	}

	// A nil want means the series is absent.
	expectGauge := func(name string, want *time.Time) {
		GinkgoHelper()
		v, ok := gatherGaugeValue(name, metricLabels)
		if want == nil {
			Expect(ok).To(BeFalse())

			return
		}
		Expect(ok).To(BeTrue())
		Expect(v).To(Equal(float64(want.Unix())))
	}

	Context("when the PVC exists", func() {
		BeforeEach(func() {
			createPVC(pvcUID)
		})

		DescribeTable("computes the gauges from all MantleBackups of the PVC",
			func(role string, specs []backupSpec, wantLastCreation, wantLastSnapshot, wantOldestUnsynced *time.Time) {
				// Stale values that must be overwritten or deleted.
				metrics.BackupLastCreationTimestampSeconds.With(metricLabels).Set(1)
				metrics.BackupLastSnapshotCreationTimestampSeconds.With(metricLabels).Set(1)
				metrics.BackupOldestUnsyncedCreationTimestampSeconds.With(metricLabels).Set(1)

				var first *mantlev1.MantleBackup
				for i, spec := range specs {
					b := createBackup(i, spec)
					if i == 0 {
						first = b
					}
				}
				update(role, first)

				expectGauge(lastCreationMetric, wantLastCreation)
				expectGauge(lastSnapshotMetric, wantLastSnapshot)
				expectGauge(oldestUnsyncedCreationMetric, wantOldestUnsynced)
			},
			// For each metric, the expected MantleBackup is neither the first nor the last
			// eligible one, so selecting by listing order instead of timestamp fails.
			Entry("primary: newest creation, newest snapshot, and oldest unsynced creation",
				RolePrimary,
				[]backupSpec{
					{hoursAfterBase: 0, captured: true, synced: true},
					{hoursAfterBase: 3, captured: true},
					{hoursAfterBase: 5},
					{hoursAfterBase: 1, captured: true},
					{hoursAfterBase: 2, captured: true},
				},
				new(creationTime(5)), new(snapshotTime(3)), new(creationTime(1)),
			),
			Entry("primary: oldest unsynced is deleted when every captured MantleBackup is synced",
				RolePrimary,
				[]backupSpec{
					{hoursAfterBase: 0, captured: true, synced: true},
					{hoursAfterBase: 1, captured: true, synced: true},
					{hoursAfterBase: 2},
				},
				new(creationTime(2)), new(snapshotTime(1)), nil,
			),
			Entry("primary: MantleBackups received as secondary, being deleted, or of another PVC are excluded",
				RolePrimary,
				[]backupSpec{
					{hoursAfterBase: 2, captured: true},
					// Each would change a value if it were counted.
					{hoursAfterBase: 0, captured: true, fromSecondary: true},
					{hoursAfterBase: 3, captured: true, deleting: true},
					{hoursAfterBase: 4, captured: true, otherPVC: true},
				},
				new(creationTime(2)), new(snapshotTime(2)), new(creationTime(2)),
			),
			Entry("primary: only last creation is set when no MantleBackup is captured",
				RolePrimary,
				[]backupSpec{
					{hoursAfterBase: 0},
				},
				new(creationTime(0)), nil, nil,
			),
			Entry("standalone: oldest unsynced is not exported",
				RoleStandalone,
				[]backupSpec{
					{hoursAfterBase: 0, captured: true},
					{hoursAfterBase: 1, captured: true},
					{hoursAfterBase: 2},
				},
				new(creationTime(2)), new(snapshotTime(1)), nil,
			),
		)
	})

	Context("when initializing at startup", func() {
		labelAsManaged := func(b *mantlev1.MantleBackup, clusterID string) {
			GinkgoHelper()
			b.Labels[domain.LabelClusterID] = clusterID
			Expect(ctrlClient.Update(context.Background(), b)).To(Succeed())
		}

		It("exports the gauges of a PVC without reconciling any of its MantleBackups", func() {
			createPVC(pvcUID)
			labelAsManaged(createBackup(0, backupSpec{hoursAfterBase: 0, captured: true, synced: true}), testManagedCephClusterID)
			labelAsManaged(createBackup(1, backupSpec{hoursAfterBase: 2, captured: true}), testManagedCephClusterID)

			mbr := NewMantleBackupReconciler(
				ctrlClient,
				ctrlClient.Scheme(),
				testManagedCephClusterID,
				RolePrimary,
				nil,
				nil,
				"dummy image",
				"",
				nil,
				nil,
				resource.MustParse("1Gi"),
				nil,
			)
			Expect(mbr.initBackupTimestampMetrics(context.Background())).To(Succeed())

			expectGauge(lastCreationMetric, new(creationTime(2)))
			expectGauge(lastSnapshotMetric, new(snapshotTime(2)))
			expectGauge(oldestUnsyncedCreationMetric, new(creationTime(2)))
		})

		It("skips MantleBackups managed by another controller", func() {
			createPVC(pvcUID)
			labelAsManaged(createBackup(0, backupSpec{hoursAfterBase: 0, captured: true}), "other-cluster-id")

			mbr := NewMantleBackupReconciler(
				ctrlClient,
				ctrlClient.Scheme(),
				testManagedCephClusterID,
				RolePrimary,
				nil,
				nil,
				"dummy image",
				"",
				nil,
				nil,
				resource.MustParse("1Gi"),
				nil,
			)
			Expect(mbr.initBackupTimestampMetrics(context.Background())).To(Succeed())

			expectGauge(lastCreationMetric, nil)
			expectGauge(lastSnapshotMetric, nil)
		})
	})

	Context("when the PVC is deleted or re-created", func() {
		It("does not update the series once the PVC is deleted", func() {
			// Values from before the PVC was deleted, which must stay as they are.
			metrics.BackupLastCreationTimestampSeconds.With(metricLabels).Set(1)
			metrics.BackupLastSnapshotCreationTimestampSeconds.With(metricLabels).Set(1)

			update(RolePrimary, createBackup(0, backupSpec{hoursAfterBase: 2, captured: true}))

			expectGauge(lastCreationMetric, new(time.Unix(1, 0)))
			expectGauge(lastSnapshotMetric, new(time.Unix(1, 0)))
			expectGauge(oldestUnsyncedCreationMetric, nil)
		})

		DescribeTable("leaves the series to the current PVC after the PVC is re-created under the same name",
			func(oldSpec backupSpec) {
				const currentPVCUID = "current-pvc-uid"
				createPVC(currentPVCUID)

				// Newer than the old PVC's one, so that an overwrite with the old values shows.
				current := createBackup(0, backupSpec{hoursAfterBase: 2, captured: true, synced: true})
				current.Labels[labelLocalBackupTargetPVCUID] = currentPVCUID
				Expect(ctrlClient.Update(context.Background(), current)).To(Succeed())
				old := createBackup(1, oldSpec)

				update(RolePrimary, current)
				update(RolePrimary, old)

				expectGauge(lastCreationMetric, new(creationTime(2)))
				expectGauge(lastSnapshotMetric, new(snapshotTime(2)))
				expectGauge(oldestUnsyncedCreationMetric, nil)
			},
			Entry("a MantleBackup of the old PVC does not overwrite the series with its older values",
				backupSpec{hoursAfterBase: 0, captured: true},
			),
			Entry("the last MantleBackup of the old PVC does not delete the series when it is being deleted",
				backupSpec{hoursAfterBase: 0, captured: true, deleting: true},
			),
		)
	})
})

var _ = Describe("backupMetricsCollector", func() {
	const (
		creationMetric         = "mantle_backup_creation_timestamp_seconds"
		syncCompletionMetric   = "mantle_backup_sync_completion_timestamp_seconds"
		infoMetric             = "mantle_backup_info"
		uncompressedSizeMetric = "mantle_backup_exported_diff_uncompressed_size_bytes"
		namespace              = "ns"
		pvcName                = "pvc"
	)
	creationTime := time.Unix(1700000000, 0)
	syncedTime := creationTime.Add(3 * time.Hour)

	newBackup := func(name string, createdAt time.Time, clusterID string, synced, deleting bool) *mantlev1.MantleBackup {
		labels := map[string]string{}
		if clusterID != "" {
			labels[domain.LabelClusterID] = clusterID
		}
		syncedStatus := metav1.ConditionFalse
		if synced {
			syncedStatus = metav1.ConditionTrue
		}
		b := newMantleBackup(name, namespace, nil, labels, deleting, 1, metav1.ConditionTrue, syncedStatus)
		b.Spec.PVC = pvcName
		b.CreationTimestamp = metav1.NewTime(createdAt)
		meta.FindStatusCondition(b.Status.Conditions, mantlev1.BackupConditionSyncedToRemote).LastTransitionTime =
			metav1.NewTime(syncedTime)

		return b
	}
	// withParts records the sizes of numRecordedParts parts of the 2 parts of backup.
	withParts := func(backup *mantlev1.MantleBackup, numRecordedParts int) *mantlev1.MantleBackup {
		backup.Status.SnapSize = new(int64(5))
		backup.Status.TransferPartSize = resource.NewQuantity(3, resource.BinarySI)
		for i := range numRecordedParts {
			backup.Status.ExportedDiffParts = append(backup.Status.ExportedDiffParts,
				mantlev1.ExportedDiffPart{PartNum: i, UncompressedSize: int64(100 + i), Size: int64(10 + i)})
		}

		return backup
	}
	// gather returns the value of each metric by the name of MantleBackup.
	gather := func(registry *prometheus.Registry) map[string]map[string]float64 {
		GinkgoHelper()
		mfs, err := registry.Gather()
		Expect(err).NotTo(HaveOccurred())

		got := map[string]map[string]float64{}
		for _, mf := range mfs {
			got[mf.GetName()] = map[string]float64{}
			for _, m := range mf.GetMetric() {
				labels := map[string]string{}
				for _, l := range m.GetLabel() {
					labels[l.GetName()] = l.GetValue()
				}
				if mf.GetName() != uncompressedSizeMetric {
					Expect(labels).To(HaveKeyWithValue("persistentvolumeclaim", pvcName))
				}
				Expect(labels).To(HaveKeyWithValue("resource_namespace", namespace))
				got[mf.GetName()][labels["mantlebackup"]] = m.GetGauge().GetValue()
			}
		}

		return got
	}
	newRegistry := func(backups ...*mantlev1.MantleBackup) *prometheus.Registry {
		GinkgoHelper()
		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()
		for _, b := range backups {
			createMantleBackupInClient(ctrlClient, b)
		}
		registry := prometheus.NewPedanticRegistry()
		Expect(registry.Register(newBackupMetricsCollector(ctrlClient, testManagedCephClusterID))).To(Succeed())

		return registry
	}
	collect := func(backups ...*mantlev1.MantleBackup) map[string]map[string]float64 {
		GinkgoHelper()

		return gather(newRegistry(backups...))
	}
	// gatherLabels returns the labels of the metric metricName of backup.
	gatherLabels := func(metricName string, backup *mantlev1.MantleBackup) map[string]string {
		GinkgoHelper()
		mfs, err := newRegistry(backup).Gather()
		Expect(err).NotTo(HaveOccurred())

		idx := slices.IndexFunc(mfs, func(mf *dto.MetricFamily) bool { return mf.GetName() == metricName })
		Expect(idx).NotTo(Equal(-1))
		Expect(mfs[idx].GetMetric()).To(HaveLen(1))
		labels := map[string]string{}
		for _, l := range mfs[idx].GetMetric()[0].GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}

		return labels
	}

	It("exports the metrics of each MantleBackup independently", func() {
		got := collect(
			newBackup("mb-a", creationTime, testManagedCephClusterID, true, false),
			newBackup("mb-b", creationTime.Add(time.Hour), testManagedCephClusterID, false, false),
		)

		Expect(got[creationMetric]).To(Equal(map[string]float64{
			"mb-a": float64(creationTime.Unix()),
			"mb-b": float64(creationTime.Add(time.Hour).Unix()),
		}))
		Expect(got[syncCompletionMetric]).To(Equal(map[string]float64{
			"mb-a": float64(syncedTime.Unix()),
		}))
		Expect(got[infoMetric]).To(Equal(map[string]float64{
			"mb-a": 1,
			"mb-b": 1,
		}))
	})

	It("exports the UID of the MantleBackup as a label of mantle_backup_info", func() {
		backup := newBackup("mb-a", creationTime, testManagedCephClusterID, false, false)
		backup.UID = "mb-a-uid"

		Expect(gatherLabels(infoMetric, backup)).To(Equal(map[string]string{
			"persistentvolumeclaim": pvcName,
			"resource_namespace":    namespace,
			"mantlebackup":          "mb-a",
			"uid":                   "mb-a-uid",
		}))
	})

	It("exports the uncompressed size of the MantleBackups whose parts are all recorded", func() {
		got := collect(
			withParts(newBackup("mb-a", creationTime, testManagedCephClusterID, true, false), 2),
			withParts(newBackup("mb-b", creationTime, testManagedCephClusterID, true, false), 1),
		)

		Expect(got[uncompressedSizeMetric]).To(Equal(map[string]float64{"mb-a": 201}))
	})

	It("exports the uncompressed size without the PVC label", func() {
		backup := withParts(newBackup("mb-a", creationTime, testManagedCephClusterID, true, false), 2)

		Expect(gatherLabels(uncompressedSizeMetric, backup)).To(Equal(map[string]string{
			"resource_namespace": namespace,
			"mantlebackup":       "mb-a",
		}))
	})

	It("does not export unmanaged, secondary-received, or deleting MantleBackups", func() {
		received := newBackup("mb-c", creationTime, testManagedCephClusterID, true, false)
		received.Annotations = map[string]string{domain.AnnotRemoteUID: "remote-uid"}

		got := collect(
			withParts(newBackup("mb-a", creationTime, "", true, false), 2),
			withParts(newBackup("mb-b", creationTime, "other-cluster", true, false), 2),
			withParts(received, 2),
			withParts(newBackup("mb-d", creationTime, testManagedCephClusterID, true, true), 2),
		)

		Expect(got).To(BeEmpty())
	})

	It("drops the metrics of a MantleBackup when it is deleted", func(ctx SpecContext) {
		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()
		mbA := newBackup("mb-a", creationTime, testManagedCephClusterID, true, false)
		controllerutil.AddFinalizer(mbA, MantleBackupFinalizerName)
		createMantleBackupInClient(ctrlClient, mbA)
		mbB := newBackup("mb-b", creationTime.Add(time.Hour), testManagedCephClusterID, true, false)
		createMantleBackupInClient(ctrlClient, mbB)
		registry := prometheus.NewPedanticRegistry()
		Expect(registry.Register(newBackupMetricsCollector(ctrlClient, testManagedCephClusterID))).To(Succeed())

		Expect(gather(registry)).To(Equal(map[string]map[string]float64{
			creationMetric: {
				"mb-a": float64(creationTime.Unix()),
				"mb-b": float64(creationTime.Add(time.Hour).Unix()),
			},
			syncCompletionMetric: {
				"mb-a": float64(syncedTime.Unix()),
				"mb-b": float64(syncedTime.Unix()),
			},
			infoMetric: {"mb-a": 1, "mb-b": 1},
		}))

		By("deleting mb-a, which stays with its finalizer")
		Expect(ctrlClient.Delete(ctx, mbA)).To(Succeed())
		Expect(ctrlClient.Get(ctx, client.ObjectKeyFromObject(mbA), mbA)).To(Succeed())
		Expect(mbA.DeletionTimestamp.IsZero()).To(BeFalse())
		Expect(gather(registry)).To(Equal(map[string]map[string]float64{
			creationMetric:       {"mb-b": float64(creationTime.Add(time.Hour).Unix())},
			syncCompletionMetric: {"mb-b": float64(syncedTime.Unix())},
			infoMetric:           {"mb-b": 1},
		}))

		By("deleting mb-b, which is removed at once")
		Expect(ctrlClient.Delete(ctx, mbB)).To(Succeed())
		Expect(gather(registry)).To(BeEmpty())
	})
})

var _ = Describe("isHighPriority", func() {
	DescribeTable("decides whether a MantleBackup has the priority label set to high",
		func(labels map[string]string, want bool) {
			backup := newMantleBackup("target", "target-ns", nil, labels, false, 1,
				metav1.ConditionTrue, metav1.ConditionFalse)
			Expect(isHighPriority(backup)).To(Equal(want))
		},
		Entry("has the priority label set to high", map[string]string{LabelBackupPriority: labelBackupPriorityHigh}, true),
		Entry("has no labels", map[string]string{}, false),
		Entry("has the priority label set to an unrecognized value",
			map[string]string{LabelBackupPriority: "low"}, false),
	)
})

var _ = Describe("syncPriorityLabelFromMBC", func() {
	const testMBCName = "test-mbc"
	const testMBCUID = "test-mbc-uid"
	const testNamespace = "target-ns"

	newMBC := func(priorityLabels map[string]string) *mantlev1.MantleBackupConfig {
		return &mantlev1.MantleBackupConfig{
			ObjectMeta: metav1.ObjectMeta{
				Name:      testMBCName,
				Namespace: testNamespace,
				UID:       testMBCUID,
				Labels:    priorityLabels,
			},
			Spec: mantlev1.MantleBackupConfigSpec{
				PVC:      "dummy-pvc",
				Schedule: "0 0 * * *",
				Expire:   "24h",
			},
		}
	}

	doTest := func(
		backupLabels map[string]string,
		mbc *mantlev1.MantleBackupConfig,
		wantPriorityLabelPresent bool,
		wantPriorityLabelValue string,
	) {
		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).
			WithIndex(&mantlev1.MantleBackupConfig{}, ".metadata.uid", func(rawObj client.Object) []string {
				return []string{string(rawObj.(*mantlev1.MantleBackupConfig).GetUID())}
			}).
			Build()
		if mbc != nil {
			Expect(ctrlClient.Create(context.Background(), mbc)).To(Succeed())
		}

		backup := newMantleBackup("target", testNamespace, nil, backupLabels, false, 1,
			metav1.ConditionTrue, metav1.ConditionFalse)
		createMantleBackupInClient(ctrlClient, backup)

		mbr := NewMantleBackupReconciler(ctrlClient,
			ctrlClient.Scheme(), testManagedCephClusterID, RolePrimary, nil, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)

		err := mbr.syncPriorityLabelFromMBC(context.Background(), backup)
		Expect(err).NotTo(HaveOccurred())

		checkPriorityLabel := func(labels map[string]string) {
			value, ok := labels[LabelBackupPriority]
			Expect(ok).To(Equal(wantPriorityLabelPresent))
			if wantPriorityLabelPresent {
				Expect(value).To(Equal(wantPriorityLabelValue))
			}
		}

		// The function both mutates backup.Labels in-memory and patches the client, so
		// check both reflect the same outcome.
		checkPriorityLabel(backup.GetLabels())

		var stored mantlev1.MantleBackup
		Expect(ctrlClient.Get(context.Background(),
			types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, &stored)).To(Succeed())
		checkPriorityLabel(stored.GetLabels())
	}

	DescribeTable("syncs backup's priority label with its MantleBackupConfig's current one", doTest,
		Entry("the MantleBackupConfig has no priority label, and neither does the backup: no-op",
			map[string]string{MantleBackupConfigUID: testMBCUID},
			newMBC(nil),
			false, "",
		),
		Entry("the MantleBackupConfig has the priority label, but the backup does not have it yet: "+
			"the label is added",
			map[string]string{MantleBackupConfigUID: testMBCUID},
			newMBC(map[string]string{LabelBackupPriority: labelBackupPriorityHigh}),
			true, labelBackupPriorityHigh,
		),
		Entry("the MantleBackupConfig no longer has the priority label, but the backup still has the "+
			"stale one: the label is removed",
			map[string]string{MantleBackupConfigUID: testMBCUID, LabelBackupPriority: labelBackupPriorityHigh},
			newMBC(nil),
			false, "",
		),
		Entry("the backup has no MantleBackupConfigUID label at all, as with a MantleBackup "+
			"created before that label existed: no-op",
			nil,
			nil,
			false, "",
		),
		Entry("MantleBackupConfigUID points to a MantleBackupConfig that has since been deleted: "+
			"no-op",
			map[string]string{MantleBackupConfigUID: "deleted-mbc-uid"},
			nil,
			false, "",
		),
	)
})

var _ = Describe("priority gate vs SnapID-ordering gate deadlock regression", func() {
	It("does not deadlock when an older non-priority backup shares a PVC with a newer high priority one", func() {
		ctx := context.Background()

		var t reporter
		mockCtrl := gomock.NewController(t)
		defer mockCtrl.Finish()
		grpcClient := proto.NewMockMantleServiceClient(mockCtrl)

		testNamespace := "priority-gate-ns"
		testPVCUID := "55555555-5555-5555-5555-555555555555"

		pvc := corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "test-pvc",
				Namespace: testNamespace,
				UID:       types.UID(testPVCUID),
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				Resources: corev1.VolumeResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
				},
			},
		}
		pvcManifest, err := json.Marshal(pvc)
		Expect(err).NotTo(HaveOccurred())

		newUnsyncedBackup := func(name string, snapID int, extraLabels map[string]string) *mantlev1.MantleBackup {
			backupLabels := map[string]string{
				domain.LabelClusterID:        testManagedCephClusterID,
				labelLocalBackupTargetPVCUID: testPVCUID,
			}
			maps.Copy(backupLabels, extraLabels)

			snapSize := int64(1 << 30)

			return &mantlev1.MantleBackup{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Labels: backupLabels},
				Status: mantlev1.MantleBackupStatus{
					PVCManifest: string(pvcManifest),
					SnapID:      &snapID,
					SnapSize:    &snapSize,
				},
			}
		}

		ctrlClient := fake.NewClientBuilder().
			WithScheme(scheme.Scheme).
			WithIndex(&mantlev1.MantleBackup{}, backupPVCUIDIndex, backupPVCUIDIndexValues).
			Build()

		// A: older SnapID, no priority label. B: newer SnapID, high priority label,
		// targeting the same PVC as A.
		backupA := newUnsyncedBackup("backup-a", 1, nil)
		Expect(ctrlClient.Create(ctx, backupA)).To(Succeed())
		backupB := newUnsyncedBackup("backup-b", 2, map[string]string{LabelBackupPriority: labelBackupPriorityHigh})
		Expect(ctrlClient.Create(ctx, backupB)).To(Succeed())

		mbr := NewMantleBackupReconciler(ctrlClient, ctrlClient.Scheme(), testManagedCephClusterID, RolePrimary,
			&PrimarySettings{Client: grpcClient}, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)

		By("A no longer waits on B's priority, since they share a PVC")
		waitA, err := mbr.shouldWaitForHigherPriorityBackup(ctx, backupA)
		Expect(err).NotTo(HaveOccurred())
		Expect(waitA).To(BeFalse())

		By("B still waits for A to sync first, per the existing SnapID ordering")
		resultReplicateB := mbr.replicateManifests(ctx, backupB)
		ctrlResultB, err := resultReplicateB.ToCtrlResult()
		Expect(err).NotTo(HaveOccurred())
		Expect(ctrlResultB).To(Equal(reconcile.RequeueAfter()))

		By("A, no longer blocked by the priority gate, can proceed through replicateManifests")
		grpcClient.EXPECT().CreateOrUpdatePVC(gomock.Any(), gomock.Any()).Times(1).
			Return(&proto.CreateOrUpdatePVCResponse{Uid: testPVCUID}, nil)
		grpcClient.EXPECT().CreateMantleBackup(gomock.Any(), gomock.Any()).Times(1).
			Return(&proto.CreateMantleBackupResponse{}, nil)
		resultReplicateA := mbr.replicateManifests(ctx, backupA)
		_, err = resultReplicateA.ToCtrlResult()
		Expect(err).NotTo(HaveOccurred())
	})

	It("does not deadlock across two PVCs, each with an older non-priority backup and a "+
		"newer high priority one", func() {
		ctx := context.Background()

		testNamespace := "priority-gate-cross-pvc-ns"

		newPVCBackup := func(pvcUID, name string, snapID int, extraLabels map[string]string) *mantlev1.MantleBackup {
			backupLabels := map[string]string{
				domain.LabelClusterID:        testManagedCephClusterID,
				labelLocalBackupTargetPVCUID: pvcUID,
			}
			maps.Copy(backupLabels, extraLabels)

			snapSize := int64(1 << 30)

			return &mantlev1.MantleBackup{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: testNamespace, Labels: backupLabels},
				Status: mantlev1.MantleBackupStatus{
					SnapID:   &snapID,
					SnapSize: &snapSize,
				},
			}
		}

		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()

		// PVC_A: backupA1 (older, no priority), backupA2 (newer, high priority).
		// PVC_B: backupB1 (older, no priority), backupB2 (newer, high priority).
		// Without the same-PVC exemption applying regardless of unrelated high priority
		// backups elsewhere, backupA1 would wait on backupB2 and backupB1 would wait on
		// backupA2, while backupA2/backupB2 each wait on their own PVC's older backup via
		// SnapID ordering: a circular wait across the two PVCs.
		backupA1 := newPVCBackup("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "backup-a1", 1, nil)
		Expect(ctrlClient.Create(ctx, backupA1)).To(Succeed())
		backupA2 := newPVCBackup("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "backup-a2", 2,
			map[string]string{LabelBackupPriority: labelBackupPriorityHigh})
		Expect(ctrlClient.Create(ctx, backupA2)).To(Succeed())
		backupB1 := newPVCBackup("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "backup-b1", 1, nil)
		Expect(ctrlClient.Create(ctx, backupB1)).To(Succeed())
		backupB2 := newPVCBackup("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", "backup-b2", 2,
			map[string]string{LabelBackupPriority: labelBackupPriorityHigh})
		Expect(ctrlClient.Create(ctx, backupB2)).To(Succeed())

		mbr := NewMantleBackupReconciler(ctrlClient,
			ctrlClient.Scheme(), testManagedCephClusterID, RolePrimary, nil, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)

		waitA1, err := mbr.shouldWaitForHigherPriorityBackup(ctx, backupA1)
		Expect(err).NotTo(HaveOccurred())
		Expect(waitA1).To(BeFalse())

		waitB1, err := mbr.shouldWaitForHigherPriorityBackup(ctx, backupB1)
		Expect(err).NotTo(HaveOccurred())
		Expect(waitB1).To(BeFalse())
	})
})

var _ = Describe("prepareForDataSynchronization", func() {
	testPVCUID := "d3b07384-d9a7-4e6b-8a3b-1f4b7b7b7b7b"
	testName := "testSnap5"
	testNamespace := "test-ns"
	primaryLabels := map[string]string{
		labelLocalBackupTargetPVCUID: testPVCUID,
	}
	secondaryLabels := map[string]string{
		labelRemoteBackupTargetPVCUID: testPVCUID,
	}
	testMantleBackup := newMantleBackup(testName, testNamespace, nil, primaryLabels,
		false, 5, metav1.ConditionTrue, metav1.ConditionFalse)

	doTest := func(
		backup *mantlev1.MantleBackup,
		primaryBackupsWithoutTarget []*mantlev1.MantleBackup,
		secondaryMantleBackups []*mantlev1.MantleBackup,
		isIncremental bool,
		isSecondaryMantleBackupSnapshotCaptured bool,
		diffFrom *mantlev1.MantleBackup,
	) {
		var t reporter
		mockCtrl := gomock.NewController(t)
		defer mockCtrl.Finish()
		grpcClient := proto.NewMockMantleServiceClient(mockCtrl)

		data, err := json.Marshal(secondaryMantleBackups)
		Expect(err).NotTo(HaveOccurred())
		grpcClient.EXPECT().ListMantleBackup(gomock.Any(),
			&proto.ListMantleBackupRequest{
				PvcUID:    testPVCUID,
				Namespace: testNamespace,
			}).Times(1).Return(
			&proto.ListMantleBackupResponse{
				MantleBackupList: data,
			}, nil)

		ctrlClient := fake.NewClientBuilder().
			WithScheme(scheme.Scheme).
			WithIndex(&mantlev1.MantleBackup{}, backupPVCUIDIndex, backupPVCUIDIndexValues).
			Build()
		Expect(ctrlClient).NotTo(BeNil())
		primaryBackups := append(primaryBackupsWithoutTarget, backup.DeepCopy())
		for _, backup := range primaryBackups {
			shouldBeDeleted := false
			if !backup.DeletionTimestamp.IsZero() {
				shouldBeDeleted = true
			}

			err := ctrlClient.Create(context.Background(), backup)
			Expect(err).NotTo(HaveOccurred())
			if shouldBeDeleted {
				// Add a finalizer to prevent the immediate deletion.
				_ = controllerutil.AddFinalizer(backup, MantleBackupFinalizerName)
				err = ctrlClient.Update(context.Background(), backup)
				Expect(err).NotTo(HaveOccurred())
				err := ctrlClient.Delete(context.Background(), backup)
				Expect(err).NotTo(HaveOccurred())
				// Check if the deletion is blocked by the finalizer.
				err = ctrlClient.Get(context.Background(), types.NamespacedName{
					Namespace: backup.Namespace,
					Name:      backup.Name,
				}, backup)
				Expect(err).NotTo(HaveOccurred())
				Expect(controllerutil.ContainsFinalizer(backup, MantleBackupFinalizerName)).To(BeTrue())
			}
		}

		mbr := NewMantleBackupReconciler(ctrlClient,
			ctrlClient.Scheme(), "test", RolePrimary, nil, nil, "dummy image", "", nil, nil, resource.MustParse("1Gi"), nil)

		ret, rr := mbr.prepareForDataSynchronization(context.Background(),
			backup, grpcClient)
		_, err = rr.ToCtrlResult()
		Expect(err).NotTo(HaveOccurred())
		Expect(ret.isIncremental).To(Equal(isIncremental))
		Expect(ret.isSecondaryMantleBackupSnapshotCaptured).To(Equal(isSecondaryMantleBackupSnapshotCaptured))
		if isIncremental {
			Expect(ret.diffFrom).NotTo(BeNil())
			Expect(ret.diffFrom.GetName()).To(Equal(diffFrom.GetName()))
		} else {
			Expect(ret.diffFrom).To(BeNil())
		}
	}

	DescribeTable("MantleBackup without annotations", doTest,
		Entry("No synced MantleBackup exists",
			testMantleBackup,
			[]*mantlev1.MantleBackup{},
			[]*mantlev1.MantleBackup{
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, false, false, nil),
		Entry("Synced but not reflected to the condition",
			testMantleBackup,
			[]*mantlev1.MantleBackup{},
			[]*mantlev1.MantleBackup{
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionTrue, metav1.ConditionUnknown),
			}, false, true, nil),
		Entry("Synced MantleBackup exists but deletionTimestamp is set on both clusters",
			testMantleBackup,
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap3", testNamespace, nil, primaryLabels, true,
					3, metav1.ConditionTrue, metav1.ConditionTrue),
			},
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap3", testNamespace, nil, secondaryLabels, true,
					3, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, false, false, nil),
		Entry("Synced MantleBackup exists but deletionTimestamp is set on the primary cluster",
			testMantleBackup,
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap3", testNamespace, nil, primaryLabels, true,
					3, metav1.ConditionTrue, metav1.ConditionTrue),
			},
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap3", testNamespace, nil, secondaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, false, false, nil),
		Entry("Synced MantleBackup exists but deletionTimestamp is set on the secondary cluster",
			testMantleBackup,
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap3", testNamespace, nil, primaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionTrue),
			},
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap3", testNamespace, nil, secondaryLabels, true,
					3, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, false, false, nil),
		Entry("The candidate for the diff origin MantleBackup does not exist on the primary cluster",
			testMantleBackup,
			[]*mantlev1.MantleBackup{},
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap3", testNamespace, nil, secondaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, false, false, nil),
		Entry("The candidate for the diff origin MantleBackup does not exist on the secondary cluster",
			testMantleBackup,
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap3", testNamespace, nil, primaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionTrue),
			},
			[]*mantlev1.MantleBackup{
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, false, false, nil),
		Entry("Incremental backup",
			testMantleBackup,
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap1", testNamespace, nil, primaryLabels, false,
					1, metav1.ConditionTrue, metav1.ConditionTrue),
				newMantleBackup("testSnap3", testNamespace, nil, primaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionTrue),
			},
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap1", testNamespace, nil, secondaryLabels, false,
					1, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup("testSnap3", testNamespace, nil, secondaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, true, false, newMantleBackup("testSnap3", testNamespace, nil, primaryLabels,
				false, 3, metav1.ConditionTrue, metav1.ConditionTrue),
		),
		Entry("Incremental backup but skips the MantleBackup which only exists on the primary cluster",
			testMantleBackup,
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap1", testNamespace, nil, primaryLabels, false,
					1, metav1.ConditionTrue, metav1.ConditionTrue),
				newMantleBackup("testSnap3", testNamespace, nil, primaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionTrue),
			},
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap1", testNamespace, nil, secondaryLabels, false,
					1, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup(testName, testNamespace, nil, secondaryLabels, false,
					5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, true, false, newMantleBackup("testSnap1", testNamespace, nil, primaryLabels,
				false, 1, metav1.ConditionTrue, metav1.ConditionTrue),
		),
	)

	syncModeFullAnnotation := map[string]string{
		annotSyncMode: syncModeFull,
	}
	syncModeIncAnnotation := map[string]string{
		annotSyncMode: syncModeIncremental,
		annotDiffFrom: "testSnap3",
	}
	DescribeTable("MantleBackup with annotations", doTest,
		Entry(`Skip search because the MantleBackup already has the "sync-mode: full" annotation.`,
			newMantleBackup(testName, testNamespace, syncModeFullAnnotation, primaryLabels,
				false, 5, metav1.ConditionTrue, metav1.ConditionFalse),
			[]*mantlev1.MantleBackup{},
			[]*mantlev1.MantleBackup{
				newMantleBackup(testName, testNamespace, syncModeFullAnnotation, secondaryLabels,
					false, 5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, false, false, nil),
		Entry(`Skip search because the MantleBackup already has the "sync-mode: incremental" annotation.`,
			newMantleBackup(testName, testNamespace, syncModeIncAnnotation, primaryLabels,
				false, 5, metav1.ConditionTrue, metav1.ConditionFalse),
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap1", testNamespace, nil, primaryLabels, false,
					1, metav1.ConditionTrue, metav1.ConditionTrue),
				newMantleBackup("testSnap3", testNamespace, nil, primaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionTrue),
			},
			[]*mantlev1.MantleBackup{
				newMantleBackup("testSnap1", testNamespace, nil, secondaryLabels, false,
					1, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup("testSnap3", testNamespace, nil, secondaryLabels, false,
					3, metav1.ConditionTrue, metav1.ConditionUnknown),
				newMantleBackup(testName, testNamespace, syncModeIncAnnotation, secondaryLabels,
					false, 5, metav1.ConditionFalse, metav1.ConditionUnknown),
			}, true, false, newMantleBackup("testSnap3", testNamespace, nil, primaryLabels,
				false, 3, metav1.ConditionTrue, metav1.ConditionTrue),
		),
	)
})

var _ = Describe("SetSynchronizing", func() {
	doTestCallOnce := func(
		target, source *mantlev1.MantleBackup,
		shouldBeError bool,
		check func(target, source *mantlev1.MantleBackup) error,
	) {
		var err error
		targetName := "target-name"
		target.SetName(targetName)
		backupNamespace := "target-ns"
		target.SetNamespace(backupNamespace)
		sourceName := "source"

		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()

		err = ctrlClient.Create(context.Background(), target)
		Expect(err).NotTo(HaveOccurred())

		var diffFrom *string
		if source != nil {
			source.SetName(sourceName)
			source.SetNamespace(backupNamespace)
			err = ctrlClient.Create(context.Background(), source)
			Expect(err).NotTo(HaveOccurred())
			diffFrom = &sourceName
		}

		secondaryServer := NewSecondaryServer(ctrlClient, "unused")
		_, err = secondaryServer.SetSynchronizing(context.Background(), &proto.SetSynchronizingRequest{
			Name:      targetName,
			Namespace: backupNamespace,
			DiffFrom:  diffFrom,
		})
		if shouldBeError {
			Expect(err).To(HaveOccurred())
		} else {
			Expect(err).NotTo(HaveOccurred())
		}

		err = ctrlClient.Get(
			context.Background(),
			types.NamespacedName{Name: targetName, Namespace: backupNamespace},
			target,
		)
		Expect(err).NotTo(HaveOccurred())
		if source != nil {
			err = ctrlClient.Get(
				context.Background(),
				types.NamespacedName{Name: sourceName, Namespace: backupNamespace},
				source,
			)
			Expect(err).NotTo(HaveOccurred())
		}
		err = check(target, source)
		Expect(err).NotTo(HaveOccurred())
	}
	DescribeTable("call SetSynchronizing once", doTestCallOnce,
		Entry(
			"a full backup should succeed",
			&mantlev1.MantleBackup{},
			nil,
			false,
			func(target, source *mantlev1.MantleBackup) error {
				syncMode, ok := target.GetAnnotations()[annotSyncMode]
				if !ok || syncMode != syncModeFull {
					return errors.New("syncMode is invalid")
				}
				if _, ok := target.GetAnnotations()[annotDiffFrom]; ok {
					return errors.New("diffFrom should not exist")
				}

				return nil
			},
		),
		Entry(
			"an incremental backup should succeed",
			&mantlev1.MantleBackup{},
			&mantlev1.MantleBackup{},
			false,
			func(target, source *mantlev1.MantleBackup) error {
				syncMode, ok := target.GetAnnotations()[annotSyncMode]
				if !ok || syncMode != syncModeIncremental {
					return errors.New("syncMode is invalid")
				}
				diffFrom, ok := target.GetAnnotations()[annotDiffFrom]
				if !ok || diffFrom != source.GetName() {
					return errors.New("diffFrom is invalid")
				}
				diffTo, ok := source.GetAnnotations()[annotDiffTo]
				if !ok || diffTo != target.GetName() {
					return errors.New("diffTo is invalid")
				}

				return nil
			},
		),
		Entry(
			"a backup should fail if target's SnapshotCaptured is True",
			&mantlev1.MantleBackup{
				Status: mantlev1.MantleBackupStatus{
					Conditions: []metav1.Condition{
						{
							Type:   mantlev1.BackupConditionSnapshotCaptured,
							Status: metav1.ConditionTrue,
						},
					},
				},
			},
			nil,
			true,
			func(_, _ *mantlev1.MantleBackup) error { return nil },
		),
	)

	doTestCallTwice := func(
		name1 string,
		diffFrom1 *string,
		name2 string,
		diffFrom2 *string,
		shouldBeError bool,
	) {
		var err error

		ctrlClient := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build()

		for _, name := range []string{"M0", "M1", "M2"} {
			err = ctrlClient.Create(context.Background(), &mantlev1.MantleBackup{
				ObjectMeta: metav1.ObjectMeta{
					Name: name,
				},
			})
			Expect(err).NotTo(HaveOccurred())
		}

		secondaryServer := NewSecondaryServer(ctrlClient, "unused")
		_, err = secondaryServer.SetSynchronizing(context.Background(), &proto.SetSynchronizingRequest{
			Name:      name1,
			Namespace: "",
			DiffFrom:  diffFrom1,
		})
		Expect(err).NotTo(HaveOccurred())
		_, err = secondaryServer.SetSynchronizing(context.Background(), &proto.SetSynchronizingRequest{
			Name:      name2,
			Namespace: "",
			DiffFrom:  diffFrom2,
		})
		if shouldBeError {
			Expect(err).To(HaveOccurred())
		} else {
			Expect(err).NotTo(HaveOccurred())
		}
	}
	m0 := "M0"
	m1 := "M1"
	m2 := "M2"
	DescribeTable("call SetSynchronizing twice", doTestCallTwice,
		Entry("case 1", m0, nil, m0, nil, false),
		Entry("case 2", m1, &m0, m1, &m0, false),
		Entry("case 3", m1, nil, m1, &m0, true),
		Entry("case 4", m1, &m0, m1, nil, true),
		Entry("case 5", m2, &m0, m2, &m1, true),
		Entry("case 6", m1, &m0, m2, &m0, true),
	)
})

type optionDummyMB func(*mantlev1.MantleBackup)

func dummyMBWithLabels(labels map[string]string) optionDummyMB {
	return func(backup *mantlev1.MantleBackup) {
		maps.Copy(backup.Labels, labels)
	}
}

func createMantleBackupUsingDummyPVC(
	ctx context.Context, name, ns string, opts ...optionDummyMB,
) (*mantlev1.MantleBackup, error) {
	pvcUID := uuid.NewUUID()

	pvc := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dummyPVCName,
			Namespace: ns,
			UID:       pvcUID,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			Resources: corev1.VolumeResourceRequirements{
				Requests: map[corev1.ResourceName]resource.Quantity{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}
	dummyPVCManifest, err := json.Marshal(pvc)
	if err != nil {
		return nil, err
	}

	pv := corev1.PersistentVolume{
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeSource: corev1.PersistentVolumeSource{
				CSI: &corev1.CSIPersistentVolumeSource{
					VolumeAttributes: map[string]string{
						"pool":      dummyPoolName,
						"imageName": dummyImageName,
					},
				},
			},
		},
	}
	dummyPVManifest, err := json.Marshal(pv)
	if err != nil {
		return nil, err
	}

	target := &mantlev1.MantleBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels: map[string]string{
				labelLocalBackupTargetPVCUID: string(pvcUID),
			},
		},
		Spec: mantlev1.MantleBackupSpec{
			PVC:    dummyPVCName,
			Expire: "1d",
		},
	}
	controllerutil.AddFinalizer(target, MantleBackupFinalizerName)
	for _, opt := range opts {
		opt(target)
	}
	if err := k8sClient.Create(ctx, target); err != nil {
		return nil, err
	}

	if err := updateStatus(ctx, k8sClient, target, func() error {
		target.Status.PVManifest = string(dummyPVManifest)
		target.Status.PVCManifest = string(dummyPVCManifest)

		return nil
	}); err != nil {
		return nil, err
	}

	return target, nil
}

func createSnapshotForMantleBackupUsingDummyPVC(
	ctx context.Context,
	cephCmd ceph.CephCmd,
	backup *mantlev1.MantleBackup,
	transferPartSize resource.Quantity,
) error {
	snapName := util.GetUniqueName("snap")
	if err := cephCmd.RBDSnapCreate(dummyPoolName, dummyImageName, snapName); err != nil {
		return err
	}
	snaps, err := cephCmd.RBDSnapLs(dummyPoolName, dummyImageName)
	if err != nil {
		return err
	}
	index := slices.IndexFunc(snaps, func(snap ceph.RBDSnapshot) bool { return snap.Name == snapName })
	if index == -1 {
		return errors.New("unreachable: not found")
	}
	if err := updateStatus(ctx, k8sClient, backup, func() error {
		backup.Status.SnapID = &snaps[index].Id
		backup.Status.SnapSize = &snaps[index].Size
		backup.Status.TransferPartSize = &transferPartSize

		return nil
	}); err != nil {
		return err
	}

	return nil
}

func getSnapshotTargetByDummyMB(
	backup *mantlev1.MantleBackup,
) (*snapshotTarget, error) {
	var pvc corev1.PersistentVolumeClaim
	err := json.Unmarshal([]byte(backup.Status.PVCManifest), &pvc)
	if err != nil {
		return nil, err
	}

	var pv corev1.PersistentVolume
	err = json.Unmarshal([]byte(backup.Status.PVManifest), &pv)
	if err != nil {
		return nil, err
	}

	imageName, ok := pv.Spec.CSI.VolumeAttributes["imageName"]
	if !ok {
		return nil, errors.New("failed to get imageName from PV")
	}
	poolName, ok := pv.Spec.CSI.VolumeAttributes["pool"]
	if !ok {
		return nil, errors.New("failed to get pool from PV")
	}

	return &snapshotTarget{
		pvc:       &pvc,
		pv:        &pv,
		imageName: imageName,
		poolName:  poolName,
	}, nil
}

var (
	defaultTransferPartSize = resource.MustParse("1Gi")
)

// The label used to test the labels of the Pods of the Jobs.
const (
	testJobPodLabelKey   = "example.com/test-label"
	testJobPodLabelValue = "test-value"
)

// makeTestAffinity returns an affinity that requires Pods to be scheduled onto
// the nodes whose "role" label is nodeRole.
func makeTestAffinity(nodeRole string) *corev1.Affinity {
	return &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{
					{
						MatchExpressions: []corev1.NodeSelectorRequirement{
							{
								Key:      "role",
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{nodeRole},
							},
						},
					},
				},
			},
		},
	}
}

// mantleBackupCacheClient lists MantleBackups from reader, which has the PVC UID
// index, since the API server rejects a field selector on a custom field. The other
// reads stay direct, so that tests need not wait for a cache to catch up.
type mantleBackupCacheClient struct {
	client.Client
	reader client.Reader
}

func (c *mantleBackupCacheClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*mantlev1.MantleBackupList); ok {
		return c.reader.List(ctx, list, opts...)
	}

	return c.Client.List(ctx, list, opts...)
}

// stalePodCacheClient lists pods instead of the actual Pods.
type stalePodCacheClient struct {
	client.Client
	pods []corev1.Pod
}

func (c *stalePodCacheClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if podList, ok := list.(*corev1.PodList); ok {
		podList.Items = c.pods

		return nil
	}

	return c.Client.List(ctx, list, opts...)
}

var _ = Describe("export and upload", func() {
	var mockCtrl *gomock.Controller
	var grpcClient *proto.MockMantleServiceClient
	var mbr *MantleBackupReconciler
	var mbCache cache.Cache
	var nsController, ns string

	createAndExportMantleBackup := func(
		ctx SpecContext,
		mbr *MantleBackupReconciler,
		name, ns string,
		isIncremental, isSecondaryMantleBackupSnapshotCaptured bool,
		diffFrom *mantlev1.MantleBackup,
	) *mantlev1.MantleBackup {
		GinkgoHelper()

		target, err := createMantleBackupUsingDummyPVC(ctx, name, ns)
		Expect(err).NotTo(HaveOccurred())

		err = createSnapshotForMantleBackupUsingDummyPVC(ctx, mbr.ceph, target, mbr.backupTransferPartSize)
		Expect(err).NotTo(HaveOccurred())

		grpcClient.EXPECT().SetSynchronizing(gomock.Any(), gomock.Any()).
			Times(1).Return(&proto.SetSynchronizingResponse{}, nil)

		ret, err := mbr.startExportAndUpload(ctx, target, &dataSyncPrepareResult{
			isIncremental:                           isIncremental,
			isSecondaryMantleBackupSnapshotCaptured: isSecondaryMantleBackupSnapshotCaptured,
			diffFrom:                                diffFrom,
		}).ToCtrlResult()
		Expect(err).NotTo(HaveOccurred())
		Expect(ret.RequeueAfter).NotTo(BeZero())

		return target
	}

	runStartExportAndUpload := func(ctx SpecContext, target *mantlev1.MantleBackup) {
		grpcClient.EXPECT().SetSynchronizing(gomock.Any(), gomock.Any()).
			Times(1).Return(&proto.SetSynchronizingResponse{}, nil)
		ret, err := mbr.startExportAndUpload(ctx, target, &dataSyncPrepareResult{
			isIncremental:                           false,
			isSecondaryMantleBackupSnapshotCaptured: false,
			diffFrom:                                nil,
		}).ToCtrlResult()
		Expect(err).NotTo(HaveOccurred())
		Expect(ret.RequeueAfter).NotTo(BeZero())
	}

	completeJob := func(ctx SpecContext, jobName string) {
		completeJob(ctx, nsController, jobName)
	}

	getJob := func(ctx SpecContext, jobName string) batchv1.Job {
		GinkgoHelper()

		var job batchv1.Job
		err := k8sClient.Get(ctx,
			types.NamespacedName{Name: jobName, Namespace: nsController}, &job)
		Expect(err).NotTo(HaveOccurred())

		return job
	}

	// createPodOfJob creates a Pod that pretends to belong to the Job, because envtest
	// doesn't run the Job controller.
	createPodOfJob := func(ctx SpecContext, jobName, containerName string) *corev1.Pod {
		GinkgoHelper()

		pod := corev1.Pod{}
		pod.SetGenerateName(jobName + "-")
		pod.SetNamespace(nsController)
		pod.SetLabels(map[string]string{batchv1.JobNameLabel: jobName})
		pod.Spec.Containers = []corev1.Container{{Name: containerName, Image: "dummy"}}
		Expect(k8sClient.Create(ctx, &pod)).To(Succeed())

		return &pod
	}

	waitJobDeleted := func(ctx SpecContext, jobName string) {
		Eventually(ctx, func(g Gomega, ctx SpecContext) {
			var job batchv1.Job
			err := k8sClient.Get(ctx,
				types.NamespacedName{Name: jobName, Namespace: nsController}, &job)
			g.Expect(err).To(HaveOccurred())
			g.Expect(aerrors.IsNotFound(err)).To(BeTrue())
		}).Should(Succeed())
	}

	ensureJobNotDeleted := func(ctx SpecContext, jobName string) {
		Consistently(ctx, func(g Gomega, ctx SpecContext) {
			var job batchv1.Job
			err := k8sClient.Get(ctx,
				types.NamespacedName{Name: jobName, Namespace: nsController}, &job)
			g.Expect(err).NotTo(HaveOccurred())
		}, "3s", "1s").Should(Succeed())
	}

	getExportDataPVC := func(
		ctx SpecContext,
		ns string,
		backup *mantlev1.MantleBackup,
		partNum int,
	) (corev1.PersistentVolumeClaim, error) {
		var pvc corev1.PersistentVolumeClaim
		err := k8sClient.Get(ctx, types.NamespacedName{
			Name:      MakeExportDataPVCName(backup, partNum),
			Namespace: ns,
		}, &pvc)

		return pvc, err
	}

	getNumOfExportDataPVCs := func(ctx SpecContext, ns string) (int, error) {
		var pvcs corev1.PersistentVolumeClaimList
		err := k8sClient.List(ctx, &pvcs, &client.ListOptions{
			Namespace: ns,
			LabelSelector: labels.SelectorFromSet(map[string]string{
				"app.kubernetes.io/name":      labelAppNameValue,
				"app.kubernetes.io/component": labelComponentExportData,
			}),
		})

		return len(pvcs.Items), err
	}

	// waitExportDataPVCTerminating waits until the export data PVC is deleted,
	// i.e., it has a deletion timestamp.
	waitExportDataPVCTerminating := func(ctx SpecContext, ns string, backup *mantlev1.MantleBackup, partNum int) {
		GinkgoHelper()

		Eventually(ctx, func(g Gomega) error {
			pvc, err := getExportDataPVC(ctx, ns, backup, partNum)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pvc.GetDeletionTimestamp().IsZero()).To(BeFalse())

			return nil
		}).Should(Succeed())
	}

	// completeExportDataPVCDeletion removes the PVC protection finalizer of the
	// export data PVC so envtest completes its deletion, and waits until the PVC
	// is completely removed.
	completeExportDataPVCDeletion := func(ctx SpecContext, ns string, backup *mantlev1.MantleBackup, partNum int) {
		GinkgoHelper()

		Eventually(ctx, func(g Gomega) error {
			pvc, err := getExportDataPVC(ctx, ns, backup, partNum)
			if aerrors.IsNotFound(err) {
				return nil
			}
			g.Expect(err).NotTo(HaveOccurred())
			pvc.SetFinalizers(nil)

			return k8sClient.Update(ctx, &pvc)
		}).Should(Succeed())

		Eventually(ctx, func(g Gomega) error {
			_, err := getExportDataPVC(ctx, ns, backup, partNum)
			g.Expect(err).To(HaveOccurred())
			g.Expect(aerrors.IsNotFound(err)).To(BeTrue())

			return nil
		}).Should(Succeed())
	}

	waitPVCDeletedAndRemoveFinalizers := func(ctx SpecContext, ns string, backup *mantlev1.MantleBackup, partNum int) {
		GinkgoHelper()

		waitExportDataPVCTerminating(ctx, ns, backup, partNum)
		completeExportDataPVCDeletion(ctx, ns, backup, partNum)
	}

	BeforeEach(func() {
		var t reporter
		mockCtrl = gomock.NewController(t)
		grpcClient = proto.NewMockMantleServiceClient(mockCtrl)

		nsController = resMgr.CreateNamespace()

		mbr = NewMantleBackupReconciler(
			k8sClient,
			scheme.Scheme,
			nsController,
			RolePrimary,
			&PrimarySettings{
				APIReader:              k8sClient,
				Client:                 grpcClient,
				ExportDataStorageClass: resMgr.StorageClassName,
				MaxExportJobs:          1,
			},
			nil,
			"dummy image",
			"dummy-secret",
			&ObjectStorageSettings{},
			&ProxySettings{
				HttpProxy:  "",
				HttpsProxy: "",
				NoProxy:    "",
			},
			resource.MustParse("1Gi"),
			nil,
		)
		mbr.ceph = testutil.NewFakeRBD()

		mockObjectStorage := objectstorage.NewMockBucket(mockCtrl)
		mockObjectStorage.EXPECT().GetSize(gomock.Any(), gomock.Any()).
			Return(int64(0), nil).AnyTimes()
		mbr.objectStorageClient = mockObjectStorage

		var err error
		mbCache, err = cache.New(cfg, cache.Options{Scheme: scheme.Scheme})
		Expect(err).NotTo(HaveOccurred())
		Expect(mbCache.IndexField(context.Background(), &mantlev1.MantleBackup{},
			backupPVCUIDIndex, backupPVCUIDIndexValues)).To(Succeed())
		cacheCtx, stopCache := context.WithCancel(context.Background())
		DeferCleanup(stopCache)
		go func() { _ = mbCache.Start(cacheCtx) }()
		_, err = mbCache.GetInformer(cacheCtx, &mantlev1.MantleBackup{})
		Expect(err).NotTo(HaveOccurred())
		mbr.Client = &mantleBackupCacheClient{Client: k8sClient, reader: mbCache}

		ns = resMgr.CreateNamespace()
	})

	AfterEach(func() {
		if mockCtrl != nil {
			mockCtrl.Finish()
		}
	})

	Context("Pod template of export and upload Jobs", func() {
		It("should set the specified affinity to the export and upload Jobs", func(ctx SpecContext) {
			exportAffinity := makeTestAffinity("export-node")
			uploadAffinity := makeTestAffinity("upload-node")
			mbr.primarySettings.ExportJobAffinity = exportAffinity
			mbr.primarySettings.UploadJobAffinity = uploadAffinity

			target := createAndExportMantleBackup(ctx, mbr, "target-affinity", ns, false, false, nil)

			exportJob := getJob(ctx, MakeExportJobName(target, 0))
			Expect(exportJob.Spec.Template.Spec.Affinity).To(Equal(exportAffinity))

			// An upload Job is created after the export Job of the same part completes.
			completeJob(ctx, MakeExportJobName(target, 0))
			runStartExportAndUpload(ctx, target)

			uploadJob := getJob(ctx, MakeUploadJobName(target, 0))
			Expect(uploadJob.Spec.Template.Spec.Affinity).To(Equal(uploadAffinity))
		})

		It("should not set any affinity if it isn't specified", func(ctx SpecContext) {
			target := createAndExportMantleBackup(ctx, mbr, "target-no-affinity", ns, false, false, nil)

			exportJob := getJob(ctx, MakeExportJobName(target, 0))
			Expect(exportJob.Spec.Template.Spec.Affinity).To(BeNil())

			completeJob(ctx, MakeExportJobName(target, 0))
			runStartExportAndUpload(ctx, target)

			uploadJob := getJob(ctx, MakeUploadJobName(target, 0))
			Expect(uploadJob.Spec.Template.Spec.Affinity).To(BeNil())
		})

		It("should set the specified labels to the Pods of the export and upload Jobs", func(ctx SpecContext) {
			mbr.jobPodLabels = map[string]string{testJobPodLabelKey: testJobPodLabelValue}

			target := createAndExportMantleBackup(ctx, mbr, "target-pod-labels", ns, false, false, nil)

			exportJob := getJob(ctx, MakeExportJobName(target, 0))
			Expect(exportJob.Spec.Template.Labels).To(HaveKeyWithValue(testJobPodLabelKey, testJobPodLabelValue))

			// An upload Job is created after the export Job of the same part completes.
			completeJob(ctx, MakeExportJobName(target, 0))
			runStartExportAndUpload(ctx, target)

			uploadJob := getJob(ctx, MakeUploadJobName(target, 0))
			Expect(uploadJob.Spec.Template.Labels).To(HaveKeyWithValue(testJobPodLabelKey, testJobPodLabelValue))
		})

		It("should not set the labels to the Pods if they aren't specified", func(ctx SpecContext) {
			target := createAndExportMantleBackup(ctx, mbr, "target-no-pod-labels", ns, false, false, nil)

			exportJob := getJob(ctx, MakeExportJobName(target, 0))
			Expect(exportJob.Spec.Template.Labels).NotTo(HaveKey(testJobPodLabelKey))

			completeJob(ctx, MakeExportJobName(target, 0))
			runStartExportAndUpload(ctx, target)

			uploadJob := getJob(ctx, MakeUploadJobName(target, 0))
			Expect(uploadJob.Spec.Template.Labels).NotTo(HaveKey(testJobPodLabelKey))
		})
	})

	Context("export", func() {
		It("should not shrink an existing export data PVC", func(ctx SpecContext) {
			mbr.primarySettings.ExportDataPVCSizeMultiplier = 2.0
			target, err := createMantleBackupUsingDummyPVC(ctx, "target-no-shrink", ns)
			Expect(err).NotTo(HaveOccurred())
			Expect(createSnapshotForMantleBackupUsingDummyPVC(
				ctx, mbr.ceph, target, mbr.backupTransferPartSize,
			)).To(Succeed())
			_, err = mbr.createOrUpdateExportDataPVC(ctx, target, 0).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			mbr.primarySettings.ExportDataPVCSizeMultiplier = 0.5
			_, err = mbr.createOrUpdateExportDataPVC(ctx, target, 0).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			pvc, err := getExportDataPVC(ctx, nsController, target, 0)
			Expect(err).NotTo(HaveOccurred())
			Expect(pvc.Spec.Resources.Requests.Storage().String()).To(Equal("2Gi"))
		})

		It("should set correct annotations after export() is called", func(ctx SpecContext) {
			// test a full backup
			target := createAndExportMantleBackup(ctx, mbr, "target", ns, false, false, nil)

			err := k8sClient.Get(ctx,
				types.NamespacedName{Name: target.GetName(), Namespace: target.GetNamespace()}, target)
			Expect(err).NotTo(HaveOccurred())
			_, ok := target.GetAnnotations()[annotDiffFrom]
			Expect(ok).To(BeFalse())

			// test an incremental backup
			target2 := createAndExportMantleBackup(ctx, mbr, "target2", ns, true, false, target)

			err = k8sClient.Get(ctx,
				types.NamespacedName{Name: target.GetName(), Namespace: target.GetNamespace()}, target)
			Expect(err).NotTo(HaveOccurred())
			diffTo, ok := target.GetAnnotations()[annotDiffTo]
			Expect(ok).To(BeTrue())
			Expect(diffTo).To(Equal(target2.GetName()))

			err = k8sClient.Get(ctx,
				types.NamespacedName{Name: target2.GetName(), Namespace: target2.GetNamespace()}, target2)
			Expect(err).NotTo(HaveOccurred())
			diffFrom, ok := target2.GetAnnotations()[annotDiffFrom]
			Expect(ok).To(BeTrue())
			Expect(diffFrom).To(Equal(target.GetName()))
		})

		It("should throttle export jobs correctly", func(ctx SpecContext) {
			getNumOfExportJobs := func(ns string) (int, error) {
				var jobs batchv1.JobList
				err := k8sClient.List(ctx, &jobs, &client.ListOptions{
					Namespace: ns,
					LabelSelector: labels.SelectorFromSet(map[string]string{
						"app.kubernetes.io/name":      labelAppNameValue,
						"app.kubernetes.io/component": labelComponentExportJob,
					}),
				})

				return len(jobs.Items), err
			}

			// create 5 different MantleBackup resources and call export() for each of them
			for i := range 5 {
				createAndExportMantleBackup(ctx, mbr, fmt.Sprintf("target1-%d", i), ns, false, false, nil)
			}

			// make sure that only 1 Job is created
			Consistently(ctx, func(g Gomega) error {
				numJobs, err := getNumOfExportJobs(nsController)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numJobs).To(Equal(1))

				return nil
			}, "1s").Should(Succeed())

			// make sure that another mantle-controller existing in a different namespace can create an export Job.
			nsController2 := resMgr.CreateNamespace()
			mbr2 := NewMantleBackupReconciler(
				k8sClient,
				scheme.Scheme,
				nsController2,
				RolePrimary,
				&PrimarySettings{
					Client:                 grpcClient,
					ExportDataStorageClass: resMgr.StorageClassName,
					MaxExportJobs:          1,
				},
				nil,
				"dummy image",
				"",
				nil,
				nil,
				resource.MustParse("1Gi"),
				nil,
			)
			mbr2.ceph = testutil.NewFakeRBD()
			ns2 := resMgr.CreateNamespace()
			createAndExportMantleBackup(ctx, mbr2, "target2", ns2, false, false, nil)
			Eventually(ctx, func(g Gomega) error {
				numJobs, err := getNumOfExportJobs(nsController2)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numJobs).To(Equal(1))

				return nil
			}).Should(Succeed())
		})

		It("should throttle export data PVCs correctly", func(ctx SpecContext) {
			// Allow unlimited export Jobs so that only the export data PVC
			// limit throttles the backups.
			mbr.primarySettings.MaxExportJobs = 0
			mbr.primarySettings.MaxExportDataPVCs = 1

			// Create 3 different MantleBackups and start exporting each of them.
			backups := make([]*mantlev1.MantleBackup, 0, 3)
			for i := range 3 {
				backup := createAndExportMantleBackup(ctx, mbr, fmt.Sprintf("target1-%d", i), ns, false, false, nil)
				backups = append(backups, backup)
			}

			// Only 1 export data PVC (of backups[0], the first exported one)
			// should be created due to MaxExportDataPVCs=1.
			Consistently(ctx, func(g Gomega) error {
				numPVCs, err := getNumOfExportDataPVCs(ctx, nsController)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numPVCs).To(Equal(1))

				return nil
			}, "1s").Should(Succeed())

			// Delete the sole export data PVC. It remains terminating because
			// of the pvc-protection finalizer, which nothing removes in envtest.
			pvc, err := getExportDataPVC(ctx, nsController, backups[0], 0)
			Expect(err).NotTo(HaveOccurred())
			err = k8sClient.Delete(ctx, &pvc)
			Expect(err).NotTo(HaveOccurred())
			waitExportDataPVCTerminating(ctx, nsController, backups[0], 0)

			// Reconcile backups[1]. The terminating PVC still occupies the
			// only PVC slot, so no new PVC should be created.
			runStartExportAndUpload(ctx, backups[1])
			Consistently(ctx, func(g Gomega) error {
				numPVCs, err := getNumOfExportDataPVCs(ctx, nsController)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numPVCs).To(Equal(1))

				return nil
			}, "1s").Should(Succeed())

			// Remove the finalizer of the terminating PVC and wait until it's
			// completely removed to free the PVC slot.
			completeExportDataPVCDeletion(ctx, nsController, backups[0], 0)

			// Reconcile backups[1] again. Now it should be able to create its
			// export data PVC, and the total number of the PVCs should get
			// back to 1.
			runStartExportAndUpload(ctx, backups[1])
			Eventually(ctx, func(g Gomega) error {
				pvc, err := getExportDataPVC(ctx, nsController, backups[1], 0)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pvc.GetDeletionTimestamp().IsZero()).To(BeTrue())

				numPVCs, err := getNumOfExportDataPVCs(ctx, nsController)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numPVCs).To(Equal(1))

				return nil
			}).Should(Succeed())

			// Make sure that another mantle-controller existing in a different
			// namespace can create an export data PVC, i.e., the PVCs are
			// counted per namespace.
			nsController2 := resMgr.CreateNamespace()
			mbr2 := NewMantleBackupReconciler(
				k8sClient,
				scheme.Scheme,
				nsController2,
				RolePrimary,
				&PrimarySettings{
					Client:                 grpcClient,
					ExportDataStorageClass: resMgr.StorageClassName,
					MaxExportJobs:          0,
					MaxExportDataPVCs:      1,
				},
				nil,
				"dummy image",
				"",
				nil,
				nil,
				resource.MustParse("1Gi"),
				nil,
			)
			mbr2.ceph = testutil.NewFakeRBD()
			ns2 := resMgr.CreateNamespace()
			createAndExportMantleBackup(ctx, mbr2, "target2", ns2, false, false, nil)
			Eventually(ctx, func(g Gomega) error {
				numPVCs, err := getNumOfExportDataPVCs(ctx, nsController2)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numPVCs).To(Equal(1))

				return nil
			}).Should(Succeed())
		})

		It("should not throttle export data PVCs when the limit is zero", func(ctx SpecContext) {
			mbr.primarySettings.MaxExportJobs = 0
			mbr.primarySettings.MaxExportDataPVCs = 0

			for i := range 3 {
				createAndExportMantleBackup(ctx, mbr, fmt.Sprintf("target-%d", i), ns, false, false, nil)
			}

			Eventually(ctx, func(g Gomega) error {
				numPVCs, err := getNumOfExportDataPVCs(ctx, nsController)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numPVCs).To(Equal(3))

				return nil
			}).Should(Succeed())
		})

		It("should complete a multi-part backup even when MaxExportDataPVCs is 1", func(ctx SpecContext) {
			mbr.primarySettings.MaxExportJobs = 0
			mbr.primarySettings.MaxExportDataPVCs = 1
			mbr.backupTransferPartSize = *resource.NewQuantity(int64(testutil.FakeRBDSnapshotSize)-1, resource.BinarySI)

			waitPodsOfJobDeleted := func(jobName string) {
				GinkgoHelper()

				Eventually(ctx, func(g Gomega) error {
					var pods corev1.PodList
					err := k8sClient.List(ctx, &pods, &client.ListOptions{
						Namespace: nsController,
						LabelSelector: labels.SelectorFromSet(map[string]string{
							batchv1.JobNameLabel: jobName,
						}),
					})
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(pods.Items).To(BeEmpty())

					return nil
				}).Should(Succeed())
			}

			// The backup is split into 2 parts because the transfer part size is
			// slightly smaller than the snapshot size.
			target := createAndExportMantleBackup(ctx, mbr, "target-multi-part", ns, false, false, nil)

			// Create dummy Pods that pretend to belong to the export and upload
			// Jobs of part 0, because envtest doesn't run the Job controller and
			// thus no Pods are created for the Jobs.
			createPodOfJob(ctx, MakeExportJobName(target, 0), "dummy")
			createPodOfJob(ctx, MakeUploadJobName(target, 0), "dummy")

			// Complete the export and upload Jobs of part 0.
			completeJob(ctx, MakeExportJobName(target, 0))
			runStartExportAndUpload(ctx, target)
			completeJob(ctx, MakeUploadJobName(target, 0))
			runStartExportAndUpload(ctx, target)

			// The Pods of the export and upload Jobs of part 0 should be deleted
			// so that the pvc-protection controller can remove the PVC of part 0.
			waitPodsOfJobDeleted(MakeExportJobName(target, 0))
			waitPodsOfJobDeleted(MakeUploadJobName(target, 0))

			// The PVC of part 0 should be deleted as soon as the upload Job of
			// part 0 completes. Otherwise, the backup would deadlock: the PVC of
			// part 1 could not be created due to MaxExportDataPVCs=1, so the
			// upload Job of part 1 would never complete, which in turn would keep
			// the PVC of part 0 undeleted.
			waitPVCDeletedAndRemoveFinalizers(ctx, nsController, target, 0)

			// Make sure part 1 can proceed and complete.
			runStartExportAndUpload(ctx, target)
			completeJob(ctx, MakeExportJobName(target, 1))
			runStartExportAndUpload(ctx, target)
			completeJob(ctx, MakeUploadJobName(target, 1))
			runStartExportAndUpload(ctx, target)
			waitPVCDeletedAndRemoveFinalizers(ctx, nsController, target, 1)
		})

		DescribeTable(
			"Deletion of completed export Jobs",
			func(ctx SpecContext, backupTransferPartSize int64, numOfParts int) {
				mbr.primarySettings.MaxExportJobs = 2
				mbr.backupTransferPartSize = *resource.NewQuantity(backupTransferPartSize, resource.BinarySI)

				target1 := createAndExportMantleBackup(ctx, mbr, "target1", ns, false, false, nil)
				target2 := createAndExportMantleBackup(ctx, mbr, "target2", ns, false, false, nil)

				for partNum := range numOfParts {
					completeJob(ctx, MakeExportJobName(target1, partNum))
					runStartExportAndUpload(ctx, target1)
					runStartExportAndUpload(ctx, target2)

					// Make sure the export Job for target 1 is deleted.
					if partNum > 0 {
						waitJobDeleted(ctx, MakeExportJobName(target1, partNum-1))
					}
				}

				// Make sure the export Job of part 0 for target 2 is NOT deleted.
				ensureJobNotDeleted(ctx, MakeExportJobName(target2, 0))
			},
			Entry("snap size < transfer part size", int64(testutil.FakeRBDSnapshotSize)+1, 1),
			Entry("snap size = transfer part size", int64(testutil.FakeRBDSnapshotSize), 1),
			Entry("snap size > transfer part size", int64(testutil.FakeRBDSnapshotSize-1), 2),
		)

		It("should use the original transfer part size if it's changed", func(ctx SpecContext) {
			// drop all items in the expire queue to avoid getting stuck
			go func() {
				for {
					select {
					case <-mbr.expireQueueCh:
					case <-ctx.Done():
						return
					}
				}
			}()
			mbr.managedCephClusterID = resMgr.ClusterID
			_, pvc, err := resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())
			backup, err := resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			origSize := *resource.NewQuantity(testutil.FakeRBDSnapshotSize-1, resource.BinarySI)
			mbr.backupTransferPartSize = origSize

			// We use reconcileLocalBackup to focus on the part size update logic.
			Eventually(func(g Gomega) {
				result, err := mbr.reconcileLocalBackup(ctx, backup).ToCtrlResult()
				g.Expect(result.IsZero()).To(BeTrue())
				g.Expect(err).NotTo(HaveOccurred())

				err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(backup.Status.TransferPartSize).NotTo(BeNil())
				g.Expect(backup.Status.TransferPartSize.Equal(origSize)).To(BeTrue())
			}).Should(Succeed())

			newSize := *resource.NewQuantity(testutil.FakeRBDSnapshotSize+1, resource.BinarySI)
			mbr.backupTransferPartSize = newSize

			Eventually(func(g Gomega) {
				result, err := mbr.reconcileLocalBackup(ctx, backup).ToCtrlResult()
				g.Expect(result.IsZero()).To(BeTrue())
				g.Expect(err).NotTo(HaveOccurred())
			}, "10s").Should(Succeed())

			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
			Expect(err).NotTo(HaveOccurred())
			Expect(backup.Status.TransferPartSize).NotTo(BeNil())
			Expect(backup.Status.TransferPartSize.Equal(origSize)).To(BeTrue())
		})
	})

	Context("recording the sizes of the exported parts", func() {
		createExportPod := func(ctx SpecContext, jobName string, phase corev1.PodPhase, message string) {
			GinkgoHelper()

			pod := createPodOfJob(ctx, jobName, exportContainerName)
			pod.Status.Phase = phase
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  exportContainerName,
				Image: "dummy",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: message}},
			}}
			Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
		}

		completeExportJob := func(ctx SpecContext, target *mantlev1.MantleBackup, partNum int, message string) {
			GinkgoHelper()

			jobName := MakeExportJobName(target, partNum)
			createExportPod(ctx, jobName, corev1.PodSucceeded, message)
			completeJob(ctx, jobName)
		}

		getExportedDiffParts := func(ctx SpecContext, target *mantlev1.MantleBackup) []mantlev1.ExportedDiffPart {
			GinkgoHelper()

			var backup mantlev1.MantleBackup
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(target), &backup)).To(Succeed())

			return backup.Status.ExportedDiffParts
		}

		BeforeEach(func() {
			// The 5Gi snapshot is split into 3 parts.
			mbr.backupTransferPartSize = resource.MustParse("2Gi")
		})

		It("should record the sizes of each part", func(ctx SpecContext) {
			// The cached Pods must be enough to reduce the load on the API server.
			mbr.primarySettings.APIReader = nil
			target := createAndExportMantleBackup(ctx, mbr, "target", ns, false, false, nil)

			// A Pod of the Job may fail before another one succeeds.
			createExportPod(ctx, MakeExportJobName(target, 0), corev1.PodFailed, "")
			for partNum := range 3 {
				completeExportJob(ctx, target, partNum,
					fmt.Sprintf(`{"uncompressedSize":%d,"size":%d}`, 100+partNum, 10+partNum))
				runStartExportAndUpload(ctx, target)
				// The part must not be recorded twice.
				runStartExportAndUpload(ctx, target)
			}

			Expect(getExportedDiffParts(ctx, target)).To(Equal([]mantlev1.ExportedDiffPart{
				{PartNum: 0, UncompressedSize: 100, Size: 10},
				{PartNum: 1, UncompressedSize: 101, Size: 11},
				{PartNum: 2, UncompressedSize: 102, Size: 12},
			}))
		})

		DescribeTable("should record the sizes even if the cache of the Pods is stale",
			func(ctx SpecContext, cachedPods []corev1.Pod) {
				target := createAndExportMantleBackup(ctx, mbr, "target", ns, false, false, nil)
				completeExportJob(ctx, target, 0, `{"uncompressedSize":100,"size":10}`)
				mbr.Client = &stalePodCacheClient{Client: mbr.Client, pods: cachedPods}
				runStartExportAndUpload(ctx, target)

				Expect(getExportedDiffParts(ctx, target)).To(Equal([]mantlev1.ExportedDiffPart{
					{PartNum: 0, UncompressedSize: 100, Size: 10},
				}))
			},
			Entry("no Pod", nil),
			Entry("only a failed Pod", []corev1.Pod{newExportPod(corev1.PodFailed, "")}),
			Entry("an unfinished Pod", []corev1.Pod{newExportPod(corev1.PodRunning, "")}),
		)

		DescribeTable("should continue the export without recording the later parts if the sizes cannot be read",
			func(ctx SpecContext, createPod bool, message string) {
				target := createAndExportMantleBackup(ctx, mbr, "target", ns, false, false, nil)
				completeExportJob(ctx, target, 0, `{"uncompressedSize":100,"size":10}`)
				runStartExportAndUpload(ctx, target)

				jobName := MakeExportJobName(target, 1)
				if createPod {
					createExportPod(ctx, jobName, corev1.PodSucceeded, message)
				}
				completeJob(ctx, jobName)
				runStartExportAndUpload(ctx, target)

				getJob(ctx, MakeExportJobName(target, 2))
				completeExportJob(ctx, target, 2, `{"uncompressedSize":102,"size":12}`)
				runStartExportAndUpload(ctx, target)

				Expect(getExportedDiffParts(ctx, target)).To(Equal([]mantlev1.ExportedDiffPart{
					{PartNum: 0, UncompressedSize: 100, Size: 10},
				}))
			},
			Entry("no Pod", false, ""),
			Entry("no termination message", true, ""),
			Entry("a termination message without the size", true, `{"uncompressedSize":101}`),
		)
	})

	Context("priority gate and export data PVC throttling", func() {
		// A regression test for https://github.com/cybozu-go/mantle/pull/341.
		It("should not deadlock when a low priority backup holds the only export data PVC slot",
			func(ctx SpecContext) {
				// Let only the export data PVC limit throttle the backups.
				mbr.primarySettings.MaxExportJobs = 0
				mbr.primarySettings.MaxExportDataPVCs = 1
				// Make every backup single-part, so that the export data PVC of part 0
				// is the last resource its backup holds. NOTE: this must be set before
				// the snapshots are created below.
				mbr.backupTransferPartSize =
					*resource.NewQuantity(int64(testutil.FakeRBDSnapshotSize), resource.BinarySI)

				nameByPVCUID := map[string]string{}

				createBackup := func(name string, highPriority bool) *mantlev1.MantleBackup {
					GinkgoHelper()

					newLabels := map[string]string{domain.LabelClusterID: nsController}
					if highPriority {
						newLabels[LabelBackupPriority] = labelBackupPriorityHigh
					}
					backup, err := createMantleBackupUsingDummyPVC(
						ctx, name, ns, dummyMBWithLabels(newLabels))
					Expect(err).NotTo(HaveOccurred())

					pvcUID := backup.GetLabels()[labelLocalBackupTargetPVCUID]
					Expect(pvcUID).NotTo(BeEmpty())

					Expect(createSnapshotForMantleBackupUsingDummyPVC(
						ctx, mbr.ceph, backup, mbr.backupTransferPartSize)).To(Succeed())

					nameByPVCUID[pvcUID] = name

					// The SnapID is written through the API server but read through the
					// cache, so wait until the cache has it.
					Eventually(ctx, func(g Gomega) {
						var cached mantlev1.MantleBackup
						g.Expect(mbCache.Get(ctx, client.ObjectKeyFromObject(backup), &cached)).To(Succeed())
						g.Expect(cached.Status.SnapID).NotTo(BeNil())
					}).Should(Succeed())

					return backup
				}

				runReplicate := func(target *mantlev1.MantleBackup) {
					GinkgoHelper()

					result := mbr.replicate(ctx, target)
					Expect(result).To(Equal(reconcile.Requeue()))
				}

				numOfExportDataPVCs := func() int {
					GinkgoHelper()

					num, err := getNumOfExportDataPVCs(ctx, nsController)
					Expect(err).NotTo(HaveOccurred())

					return num
				}

				grpcClient.EXPECT().SetSynchronizing(gomock.Any(), gomock.Any()).AnyTimes().
					Return(&proto.SetSynchronizingResponse{}, nil)
				grpcClient.EXPECT().CreateOrUpdatePVC(gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(func(_ context.Context, req *proto.CreateOrUpdatePVCRequest,
						_ ...grpc.CallOption) (*proto.CreateOrUpdatePVCResponse, error) {
						var pvc corev1.PersistentVolumeClaim
						Expect(json.Unmarshal(req.GetPvc(), &pvc)).To(Succeed())

						return &proto.CreateOrUpdatePVCResponse{
							Uid: pvc.GetAnnotations()[domain.AnnotRemoteUID],
						}, nil
					})
				grpcClient.EXPECT().CreateMantleBackup(gomock.Any(), gomock.Any()).AnyTimes().
					Return(&proto.CreateMantleBackupResponse{}, nil)
				// The secondary MantleBackup of the same name must exist and must not
				// have captured its snapshot yet.
				grpcClient.EXPECT().ListMantleBackup(gomock.Any(), gomock.Any()).AnyTimes().
					DoAndReturn(func(_ context.Context, req *proto.ListMantleBackupRequest,
						_ ...grpc.CallOption) (*proto.ListMantleBackupResponse, error) {
						name, ok := nameByPVCUID[req.GetPvcUID()]
						Expect(ok).To(BeTrue())
						data, err := json.Marshal([]*mantlev1.MantleBackup{
							newMantleBackup(name, req.GetNamespace(), nil, nil, false, 1,
								metav1.ConditionFalse, metav1.ConditionFalse),
						})
						Expect(err).NotTo(HaveOccurred())

						return &proto.ListMantleBackupResponse{MantleBackupList: data}, nil
					})

				By("(1) filling the only export data PVC slot with a low priority backup")
				low := createBackup("low-priority", false)
				runReplicate(low) // creates the export data PVC and export Job of part 0
				completeJob(ctx, MakeExportJobName(low, 0))
				runReplicate(low) // creates the upload Job of part 0
				// Complete the upload Job WITHOUT reconciling low afterwards: the export
				// data PVC of part 0 is not released yet and keeps occupying the only slot.
				completeJob(ctx, MakeUploadJobName(low, 0))
				pvc, err := getExportDataPVC(ctx, nsController, low, 0)
				Expect(err).NotTo(HaveOccurred())
				Expect(pvc.GetDeletionTimestamp().IsZero()).To(BeTrue())
				Expect(numOfExportDataPVCs()).To(Equal(1))

				By("(2) a high priority backup can't create its export data PVC")
				high := createBackup("high-priority", true)
				runReplicate(high)
				_, err = getExportDataPVC(ctx, nsController, high, 0)
				Expect(aerrors.IsNotFound(err)).To(BeTrue())
				Expect(numOfExportDataPVCs()).To(Equal(1))

				By("(3) the low priority backup releases its export data PVC")
				// Before the fix, the low priority backup waited for the unsynced high
				// priority one and returned a slow requeue, so it never released its
				// export data PVC and no backup could make progress, whatever its
				// priority was: a deadlock.
				runReplicate(low)
				waitPVCDeletedAndRemoveFinalizers(ctx, nsController, low, 0)

				By("(4) the high priority backup takes the freed export data PVC slot")
				runReplicate(high)
				pvc, err = getExportDataPVC(ctx, nsController, high, 0)
				Expect(err).NotTo(HaveOccurred())
				Expect(pvc.GetDeletionTimestamp().IsZero()).To(BeTrue())
				Expect(numOfExportDataPVCs()).To(Equal(1))
			})
	})

	Context("upload", func() {
		DescribeTable(
			"Deletion of completed upload Jobs",
			func(ctx SpecContext, backupTransferPartSize int64, numOfParts int) {
				mbr.primarySettings.MaxExportJobs = 2
				mbr.backupTransferPartSize = *resource.NewQuantity(backupTransferPartSize, resource.BinarySI)

				target1 := createAndExportMantleBackup(ctx, mbr, "target1", ns, false, false, nil)
				target2 := createAndExportMantleBackup(ctx, mbr, "target2", ns, false, false, nil)

				// Complete all export Jobs
				for partNum := range numOfParts {
					completeJob(ctx, MakeExportJobName(target1, partNum))
					runStartExportAndUpload(ctx, target1)
					completeJob(ctx, MakeExportJobName(target2, partNum))
					runStartExportAndUpload(ctx, target2)
				}

				// Complete upload Jobs and check that they are deleted.
				for partNum := range numOfParts {
					completeJob(ctx, MakeUploadJobName(target1, partNum))
					runStartExportAndUpload(ctx, target1)
					runStartExportAndUpload(ctx, target2)

					// Make sure the upload Job for target 1 is deleted.
					if partNum > 0 {
						waitJobDeleted(ctx, MakeUploadJobName(target1, partNum-1))
					}
				}

				// Make sure the upload Job of part 0 for target 2 is NOT deleted.
				ensureJobNotDeleted(ctx, MakeUploadJobName(target2, 0))
			},
			Entry("snap size < transfer part size", int64(testutil.FakeRBDSnapshotSize)+1, 1),
			Entry("snap size = transfer part size", int64(testutil.FakeRBDSnapshotSize), 1),
			Entry("snap size > transfer part size", int64(testutil.FakeRBDSnapshotSize-1), 2),
		)

		It("should set backup_exported_diff_size_bytes to the total size of the uploaded parts", func(ctx SpecContext) {
			const numOfParts = 2
			const partSize = int64(100)
			// A transfer part size smaller than the snapshot size splits the backup into 2 parts.
			mbr.backupTransferPartSize = *resource.NewQuantity(int64(testutil.FakeRBDSnapshotSize-1), resource.BinarySI)

			// Stub GetSize to return a fixed size for every part.
			mockObjectStorage := objectstorage.NewMockBucket(mockCtrl)
			mockObjectStorage.EXPECT().GetSize(gomock.Any(), gomock.Any()).
				Return(partSize, nil).AnyTimes()
			mbr.objectStorageClient = mockObjectStorage

			target := createAndExportMantleBackup(ctx, mbr, "target", ns, false, false, nil)

			// Complete all export Jobs.
			for partNum := range numOfParts {
				completeJob(ctx, MakeExportJobName(target, partNum))
				runStartExportAndUpload(ctx, target)
			}
			// Complete all upload Jobs.
			for partNum := range numOfParts {
				completeJob(ctx, MakeUploadJobName(target, partNum))
				runStartExportAndUpload(ctx, target)
			}

			value, found := gatherGaugeValue("mantle_backup_exported_diff_size_bytes", map[string]string{
				"persistentvolumeclaim": target.Spec.PVC,
				"resource_namespace":    target.GetNamespace(),
				"mantlebackup":          target.GetName(),
			})
			Expect(found).To(BeTrue())
			Expect(value).To(Equal(float64(numOfParts * partSize)))
		})
	})
})

var _ = DescribeTable("getExportedDiffPartFromPods",
	func(pods []corev1.Pod, wantErr string) {
		part, err := getExportedDiffPartFromPods(pods, 1)
		if wantErr != "" {
			Expect(err).To(MatchError(ContainSubstring(wantErr)))

			return
		}
		Expect(err).NotTo(HaveOccurred())
		Expect(part).To(Equal(mantlev1.ExportedDiffPart{PartNum: 1, UncompressedSize: 100, Size: 10}))
	},
	Entry("no Pod", nil, "no succeeded Pod"),
	Entry("no succeeded Pod",
		[]corev1.Pod{newExportPod(corev1.PodFailed, `{"uncompressedSize":100,"size":10}`)},
		"no succeeded Pod"),
	Entry("a failed Pod and a succeeded Pod",
		[]corev1.Pod{
			newExportPod(corev1.PodFailed, ""),
			newExportPod(corev1.PodSucceeded, `{"uncompressedSize":100,"size":10}`),
		},
		""),
	Entry("no status of the export container",
		[]corev1.Pod{{Status: corev1.PodStatus{Phase: corev1.PodSucceeded}}},
		"no terminated status of the export container"),
	Entry("no termination message",
		[]corev1.Pod{newExportPod(corev1.PodSucceeded, "")},
		"no termination message"),
	Entry("a termination message that is not JSON",
		[]corev1.Pod{newExportPod(corev1.PodSucceeded, "not JSON")},
		"failed to parse the termination message"),
	Entry("a termination message without the size",
		[]corev1.Pod{newExportPod(corev1.PodSucceeded, `{"uncompressedSize":100}`)},
		"lacks the sizes"),
)

// newExportPod returns a Pod of an export Job whose export container has terminated with message.
func newExportPod(phase corev1.PodPhase, message string) corev1.Pod {
	var pod corev1.Pod
	pod.SetName("pod")
	pod.Status.Phase = phase
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  exportContainerName,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: message}},
	}}

	return pod
}

var _ = Describe("calculateExportDataPVCSize", func() {
	DescribeTable("calculates capacity from a transfer part size and multiplier",
		func(transferPartSize string, multiplier float64, want string) {
			got, err := calculateExportDataPVCSize(
				new(resource.MustParse(transferPartSize)), multiplier)
			Expect(err).NotTo(HaveOccurred())
			Expect(got.String()).To(Equal(want))
		},
		Entry("uses the default multiplier", "1Gi", DefaultExportDataPVCSizeMultiplier, "2Gi"),
		Entry("uses a configured multiplier", "1Gi", 3.0, "3Gi"),
		Entry("uses a fractional multiplier above the minimum size", "4Gi", 0.5, "2Gi"),
		Entry("applies the minimum size to a fractional multiplier", "1Gi", 0.5, "1Gi"),
		Entry("Rounding after multiplying", "2Gi", 0.5001, "1Gi"),
		Entry("Rounding up small part after multiplying", "256Mi", 3.0, "1Gi"),
	)

})

var _ = Describe("import", func() {
	var mockCtrl *gomock.Controller
	var mbr *MantleBackupReconciler
	var nsController, ns string
	var mockObjectStorage *objectstorage.MockBucket

	BeforeEach(func() {
		var t reporter
		mockCtrl = gomock.NewController(t)
		mockObjectStorage = objectstorage.NewMockBucket(mockCtrl)

		nsController = resMgr.ClusterID

		mbr = NewMantleBackupReconciler(
			k8sClient,
			scheme.Scheme,
			nsController,
			RoleSecondary,
			nil,
			nil,
			"dummy-image",
			"dummy-env-secret",
			&ObjectStorageSettings{},
			nil,
			resource.MustParse("1Gi"),
			nil,
		)
		mbr.objectStorageClient = mockObjectStorage
		mbr.ceph = testutil.NewFakeRBD()

		ns = resMgr.CreateNamespace()
	})

	AfterEach(func() {
		if mockCtrl != nil {
			mockCtrl.Finish()
		}
	})

	createAndReconcileImportJob := func(
		ctx SpecContext,
		mbr *MantleBackupReconciler,
		name, ns string,
	) {
		GinkgoHelper()

		target, err := createMantleBackupUsingDummyPVC(ctx, name, ns)
		Expect(err).NotTo(HaveOccurred())

		err = updateStatus(ctx, k8sClient, target, func() error {
			target.Status.SnapSize = new(int64(testutil.FakeRBDSnapshotSize))
			transferPartSize := resource.MustParse("1Gi")
			target.Status.TransferPartSize = &transferPartSize

			return nil
		})
		Expect(err).NotTo(HaveOccurred())

		snapshotTarget, err := getSnapshotTargetByDummyMB(target)
		Expect(err).NotTo(HaveOccurred())

		_, err = mbr.reconcileImportJob(ctx, target, snapshotTarget, -1).ToCtrlResult()
		Expect(err).NotTo(HaveOccurred())
	}

	DescribeTable("isExportDataAlreadyUploaded: inputs and outputs",
		func(ctx SpecContext, gotExist, gotError, expectUploaded, expectError bool) {
			mockObjectStorage.EXPECT().Exists(gomock.Any(), gomock.Eq("name-uid-0.bin")).DoAndReturn(
				func(_ context.Context, _ string) (bool, error) {
					if gotError {
						return gotExist, errors.New("error")
					}

					return gotExist, nil
				})
			uploaded, rr := mbr.isExportDataAlreadyUploaded(ctx, &mantlev1.MantleBackup{
				ObjectMeta: metav1.ObjectMeta{
					Name: "name",
					Annotations: map[string]string{
						domain.AnnotRemoteUID: "uid",
					},
				},
			}, 0)
			_, err := rr.ToCtrlResult()
			if expectError {
				Expect(err).To(HaveOccurred())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}
			Expect(uploaded).To(Equal(expectUploaded))
		},
		Entry("exist", true, false, true, false),
		Entry("not exist", false, false, false, false),
		Entry("error", false, true, false, true),
	)

	Context("Pod template of import Jobs", func() {
		createImportJob := func(ctx SpecContext, name string) *batchv1.Job {
			GinkgoHelper()

			backup, err := createMantleBackupUsingDummyPVC(ctx, name, ns)
			Expect(err).NotTo(HaveOccurred())

			err = updateStatus(ctx, k8sClient, backup, func() error {
				backup.Status.SnapSize = new(int64(testutil.FakeRBDSnapshotSize))
				transferPartSize := resource.MustParse("1Gi")
				backup.Status.TransferPartSize = &transferPartSize

				return nil
			})
			Expect(err).NotTo(HaveOccurred())

			snapshotTarget, err := getSnapshotTargetByDummyMB(backup)
			Expect(err).NotTo(HaveOccurred())

			mockObjectStorage.EXPECT().Exists(gomock.Any(), gomock.Any()).
				Return(true, nil).AnyTimes()

			_, err = mbr.reconcileImportJob(ctx, backup, snapshotTarget, -1).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			var importJob batchv1.Job
			err = k8sClient.Get(ctx, types.NamespacedName{
				Name:      MakeImportJobName(backup, 0),
				Namespace: nsController,
			}, &importJob)
			Expect(err).NotTo(HaveOccurred())

			return &importJob
		}

		It("should set the specified affinity to the import Job", func(ctx SpecContext) {
			importAffinity := makeTestAffinity("import-node")
			mbr.secondarySettings = &SecondarySettings{ImportJobAffinity: importAffinity}

			importJob := createImportJob(ctx, "target-affinity")
			Expect(importJob.Spec.Template.Spec.Affinity).To(Equal(importAffinity))
		})

		It("should not set any affinity if it isn't specified", func(ctx SpecContext) {
			importJob := createImportJob(ctx, "target-no-affinity")
			Expect(importJob.Spec.Template.Spec.Affinity).To(BeNil())
		})

		It("should set the specified labels to the Pod of the import Job", func(ctx SpecContext) {
			mbr.jobPodLabels = map[string]string{testJobPodLabelKey: testJobPodLabelValue}

			importJob := createImportJob(ctx, "target-pod-labels")
			Expect(importJob.Spec.Template.Labels).To(HaveKeyWithValue(testJobPodLabelKey, testJobPodLabelValue))
		})

		It("should not set the labels to the Pod if they aren't specified", func(ctx SpecContext) {
			importJob := createImportJob(ctx, "target-no-pod-labels")
			Expect(importJob.Spec.Template.Labels).NotTo(HaveKey(testJobPodLabelKey))
		})
	})

	Context("reconcileImportJob", func() {
		It("should work correctly", func(ctx SpecContext) {
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())

			// set .status.snapSize and .status.transferPartSize
			err = updateStatus(ctx, k8sClient, backup, func() error {
				backup.Status.SnapSize = new(int64(testutil.FakeRBDSnapshotSize))
				transferPartSize := resource.MustParse("1Gi")
				backup.Status.TransferPartSize = &transferPartSize

				return nil
			})
			Expect(err).NotTo(HaveOccurred())

			snapshotTarget, err := getSnapshotTargetByDummyMB(backup)
			Expect(err).NotTo(HaveOccurred())

			mockObjectStorage.EXPECT().Exists(gomock.Any(), gomock.Eq("target--0.bin")).DoAndReturn(
				func(_ context.Context, _ string) (bool, error) {
					return true, nil
				}).Times(2)

			// The first call to reconcileImportJob should create an import Job
			res, err := mbr.reconcileImportJob(ctx, backup, snapshotTarget, -1).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).NotTo(BeZero())

			var importJob batchv1.Job
			err = k8sClient.Get(ctx, types.NamespacedName{
				Name:      MakeImportJobName(backup, 0),
				Namespace: nsController,
			}, &importJob)
			Expect(err).NotTo(HaveOccurred())

			Expect(importJob.Spec.PodReplacementPolicy).To(Equal(new(batchv1.Failed)))

			// The successive calls should return ctrl.Result{Requeue: true} until the import Job is completed.
			res, err = mbr.reconcileImportJob(ctx, backup, snapshotTarget, -1).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.RequeueAfter).NotTo(BeZero())

			// Make the import Job completed.
			completeJob(ctx, importJob.GetNamespace(), importJob.GetName())

			// Finally, the call should return (ctrl.Result{}, nil)
			largestCompletedPartNum := int(testutil.FakeRBDSnapshotSize/backup.Status.TransferPartSize.Value() - 1)
			res, err = mbr.reconcileImportJob(ctx, backup, snapshotTarget, largestCompletedPartNum).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
		})
	})

	Context("import job throttling", func() {
		It("should throttle import jobs correctly", func(ctx SpecContext) {
			nsController = resMgr.CreateNamespace()
			mbr = NewMantleBackupReconciler(
				k8sClient,
				scheme.Scheme,
				nsController,
				RoleSecondary,
				nil,
				&SecondarySettings{
					MaxImportJobs: 1,
				},
				"dummy-image",
				"dummy-env-secret",
				&ObjectStorageSettings{},
				nil,
				resource.MustParse("1Gi"),
				nil,
			)
			mbr.objectStorageClient = mockObjectStorage
			mbr.ceph = testutil.NewFakeRBD()

			getNumOfImportJobs := func(ns string) (int, error) {
				var jobs batchv1.JobList
				err := k8sClient.List(ctx, &jobs, &client.ListOptions{
					Namespace: ns,
					LabelSelector: labels.SelectorFromSet(map[string]string{
						"app.kubernetes.io/name":      labelAppNameValue,
						"app.kubernetes.io/component": labelComponentImportJob,
					}),
				})

				return len(jobs.Items), err
			}

			mockObjectStorage.EXPECT().Exists(gomock.Any(), gomock.Any()).
				Return(true, nil).AnyTimes()

			// create 5 different MantleBackup resources and call reconcileImportJob for each of them
			for i := range 5 {
				createAndReconcileImportJob(ctx, mbr, fmt.Sprintf("target1-%d", i), ns)
			}

			// make sure that only 1 Job is created
			Consistently(ctx, func(g Gomega) error {
				numJobs, err := getNumOfImportJobs(nsController)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numJobs).To(Equal(1))

				return nil
			}, "1s").Should(Succeed())

			// make sure that another mantle-controller existing in a different namespace can create an import Job
			nsController2 := resMgr.CreateNamespace()
			mbr2 := NewMantleBackupReconciler(
				k8sClient,
				scheme.Scheme,
				nsController2,
				RoleSecondary,
				nil,
				&SecondarySettings{
					MaxImportJobs: 1,
				},
				"dummy-image",
				"dummy-env-secret",
				&ObjectStorageSettings{},
				nil,
				resource.MustParse("1Gi"),
				nil,
			)
			mbr2.objectStorageClient = mockObjectStorage
			mbr2.ceph = testutil.NewFakeRBD()
			ns2 := resMgr.CreateNamespace()
			createAndReconcileImportJob(ctx, mbr2, "target2", ns2)
			Eventually(ctx, func(g Gomega) error {
				numJobs, err := getNumOfImportJobs(nsController2)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(numJobs).To(Equal(1))

				return nil
			}).Should(Succeed())
		})
	})

	Context("markSecondarySnapshotCaptured", func() {
		It("should work correctly", func(ctx SpecContext) {
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())

			snapshotTarget, err := getSnapshotTargetByDummyMB(backup)
			Expect(err).NotTo(HaveOccurred())

			// Make dummy snapshot.
			err = mbr.ceph.RBDSnapCreate(snapshotTarget.poolName, snapshotTarget.imageName, backup.GetName())
			Expect(err).NotTo(HaveOccurred())
			dummySnapshot, err := ceph.FindRBDSnapshot(mbr.ceph, snapshotTarget.poolName, snapshotTarget.imageName, backup.GetName())
			Expect(err).NotTo(HaveOccurred())

			_, err = mbr.markSecondarySnapshotCaptured(ctx, backup, snapshotTarget).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
			Expect(err).NotTo(HaveOccurred())
			Expect(backup.IsSnapshotCaptured()).To(BeTrue())
			Expect(*backup.Status.SnapID).To(Equal(dummySnapshot.Id))
		})
	})

	// Utility functions used in the tests for primaryCleanup and secondaryCleanup.
	createTargetBackup := func(ctx SpecContext, name string, diffFrom, remoteUID *string) *mantlev1.MantleBackup {
		GinkgoHelper()
		backup, err := createMantleBackupUsingDummyPVC(ctx, name, ns)
		Expect(err).NotTo(HaveOccurred())
		m := map[string]string{}
		if diffFrom == nil {
			m[annotSyncMode] = syncModeFull
		} else {
			m[annotSyncMode] = syncModeIncremental
			m[annotDiffFrom] = *diffFrom
		}
		if remoteUID != nil {
			m[domain.AnnotRemoteUID] = *remoteUID
		}
		backup.SetAnnotations(m)
		err = k8sClient.Update(ctx, backup)
		Expect(err).NotTo(HaveOccurred())
		err = createSnapshotForMantleBackupUsingDummyPVC(ctx, mbr.ceph, backup, defaultTransferPartSize)
		Expect(err).NotTo(HaveOccurred())

		return backup
	}
	createJob := func(ctx context.Context, name string) {
		GinkgoHelper()
		var job batchv1.Job
		job.SetName(name)
		job.SetNamespace(nsController)
		job.Spec.Template.Spec.RestartPolicy = corev1.RestartPolicyOnFailure
		job.Spec.Template.Spec.Containers = []corev1.Container{{Name: "dummy", Image: "dummy"}}
		err := k8sClient.Create(ctx, &job)
		Expect(err).NotTo(HaveOccurred())
	}
	createPVC := func(ctx context.Context, name string) {
		GinkgoHelper()
		var pvc corev1.PersistentVolumeClaim
		pvc.SetName(name)
		pvc.SetNamespace(nsController)
		pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
		pvc.Spec.Resources.Requests = corev1.ResourceList(map[corev1.ResourceName]resource.Quantity{
			"storage": resource.MustParse("1Gi"),
		})
		err := k8sClient.Create(ctx, &pvc)
		Expect(err).NotTo(HaveOccurred())
	}
	checkPVCDeleted := func(ctx context.Context, name string) {
		GinkgoHelper()
		// Check that PVC has deletionTimestamp
		var pvc corev1.PersistentVolumeClaim
		err := k8sClient.Get(
			ctx,
			types.NamespacedName{Name: name, Namespace: nsController},
			&pvc,
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.GetDeletionTimestamp().IsZero()).To(BeFalse())
	}
	checkPVCExists := func(ctx context.Context, name string) {
		GinkgoHelper()
		var pvc corev1.PersistentVolumeClaim
		err := k8sClient.Get(
			ctx,
			types.NamespacedName{Name: name, Namespace: nsController},
			&pvc,
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(pvc.GetDeletionTimestamp().IsZero()).To(BeTrue())
	}
	checkJobDeleted := func(ctx context.Context, name string) {
		GinkgoHelper()
		var job batchv1.Job
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: nsController}, &job)
		Expect(err).To(HaveOccurred())
		Expect(aerrors.IsNotFound(err)).To(BeTrue())
	}
	checkJobExists := func(ctx context.Context, name string) {
		GinkgoHelper()
		var job batchv1.Job
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: nsController}, &job)
		Expect(err).NotTo(HaveOccurred())
		Expect(job.GetDeletionTimestamp().IsZero()).To(BeTrue())
	}
	// checkJobBeingDeletedInForeground checks that the Job has been deleted
	// with Foreground propagation and is still waiting for its Pods to be gone.
	checkJobBeingDeletedInForeground := func(ctx context.Context, name string) {
		GinkgoHelper()
		var job batchv1.Job
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: nsController}, &job)
		Expect(err).NotTo(HaveOccurred())
		Expect(job.GetDeletionTimestamp().IsZero()).To(BeFalse())
		Expect(job.GetFinalizers()).To(ContainElement(metav1.FinalizerDeleteDependents))
	}
	// finishForegroundDeletionOfJob simulates the garbage collector finishing
	// the Foreground deletion of the Job once all its Pods are gone. envtest
	// has no garbage collector, so the Job would otherwise keep the
	// foregroundDeletion finalizer forever.
	finishForegroundDeletionOfJob := func(ctx context.Context, name string) {
		GinkgoHelper()
		checkJobBeingDeletedInForeground(ctx, name)
		var job batchv1.Job
		err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: nsController}, &job)
		Expect(err).NotTo(HaveOccurred())
		controllerutil.RemoveFinalizer(&job, metav1.FinalizerDeleteDependents)
		err = k8sClient.Update(ctx, &job)
		Expect(err).NotTo(HaveOccurred())
		checkJobDeleted(ctx, name)
	}

	Context("primaryCleanup", func() {
		// Utility functions used in the tests for primaryCleanup.
		createExportAndUploadJobs := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			GinkgoHelper()
			createJob(ctx, MakeExportJobName(backup, 0))
			createJob(ctx, MakeUploadJobName(backup, 0))
		}
		createExportDataPVC := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			GinkgoHelper()
			createPVC(ctx, MakeExportDataPVCName(backup, 0))
		}
		checkExportAndUploadJobsDeleted := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			GinkgoHelper()
			checkJobDeleted(ctx, MakeExportJobName(backup, 0))
			checkJobDeleted(ctx, MakeUploadJobName(backup, 0))
		}
		checkExportDataPVCDeleted := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			GinkgoHelper()
			checkPVCDeleted(ctx, MakeExportDataPVCName(backup, 0))
		}

		It("should delete annotations, Jobs, and PVCs", func(ctx SpecContext) {
			// Create source MantleBackup
			source, err := createMantleBackupUsingDummyPVC(ctx, "source", ns)
			Expect(err).NotTo(HaveOccurred())
			source.SetAnnotations(map[string]string{
				annotDiffTo: "target",
			})
			err = k8sClient.Update(ctx, source)
			Expect(err).NotTo(HaveOccurred())
			err = createSnapshotForMantleBackupUsingDummyPVC(ctx, mbr.ceph, source, defaultTransferPartSize)
			Expect(err).NotTo(HaveOccurred())

			// Create target MantleBackup
			backup := createTargetBackup(ctx, "target", new("source"), nil)

			// Create export and upload Jobs
			createExportAndUploadJobs(ctx, backup)

			// Create export data PVC
			createExportDataPVC(ctx, backup)

			// Perform primaryCleanup
			res, err := mbr.primaryCleanup(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())

			// Check that sync-mode and diff-from annotations of the target MantleBackup are deleted
			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
			Expect(err).NotTo(HaveOccurred())
			_, ok := backup.GetAnnotations()[annotDiffFrom]
			Expect(ok).To(BeFalse())
			_, ok = backup.GetAnnotations()[annotSyncMode]
			Expect(ok).To(BeFalse())

			// Check that diff-to annotation of the source MantleBackup are deleted
			err = k8sClient.Get(ctx, types.NamespacedName{Name: source.GetName(), Namespace: source.GetNamespace()}, source)
			Expect(err).NotTo(HaveOccurred())
			_, ok = source.GetAnnotations()[annotDiffTo]
			Expect(ok).To(BeFalse())

			// Check that the Jobs are deleted
			checkExportAndUploadJobsDeleted(ctx, backup)

			// Check that PVC has deletionTimestamp
			checkExportDataPVCDeleted(ctx, backup)
		})

		It("should work correctly if deletionTimestamp is set", func(ctx SpecContext) {
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())
			err = createSnapshotForMantleBackupUsingDummyPVC(ctx, mbr.ceph, backup, defaultTransferPartSize)
			Expect(err).NotTo(HaveOccurred())

			err = k8sClient.Delete(ctx, backup)
			Expect(err).NotTo(HaveOccurred())

			// fetch the latest resourceVersion
			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
			Expect(err).NotTo(HaveOccurred())

			res, err := mbr.primaryCleanup(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())

			// SyncedToRemote should NOT be true.
			Expect(backup.IsSynced()).To(BeFalse())
		})

		It("should not delete unrelated resources", func(ctx SpecContext) {
			// Arrange
			backup1 := createTargetBackup(ctx, "backup1", nil, nil)
			backup2 := createTargetBackup(ctx, "backup2", nil, nil)
			createExportAndUploadJobs(ctx, backup1)
			createExportAndUploadJobs(ctx, backup2)
			createExportDataPVC(ctx, backup1)
			createExportDataPVC(ctx, backup2)

			// Act
			res, err := mbr.primaryCleanup(ctx, backup1).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())

			// Assert
			// The resources for backup1 should be removed.
			checkExportAndUploadJobsDeleted(ctx, backup1)
			checkExportDataPVCDeleted(ctx, backup1)

			// The resources for backup2 should NOT be removed.
			checkJobExists(ctx, MakeExportJobName(backup2, 0))
			checkJobExists(ctx, MakeUploadJobName(backup2, 0))
			checkPVCExists(ctx, MakeExportDataPVCName(backup2, 0))
		})
	})

	Context("secondaryCleanup", func() {
		// Utility functions used in the tests for secondaryCleanup.
		createZeroOutAndImportJobs := func(ctx SpecContext, backup *mantlev1.MantleBackup) {
			GinkgoHelper()
			for _, name := range []string{MakeZeroOutJobName(backup), MakeImportJobName(backup, 0)} {
				createJob(ctx, name)
			}
		}
		createZeroOutDataPVC := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			GinkgoHelper()
			createPVC(ctx, MakeZeroOutPVCName(backup))
		}
		createZeroOutDataPV := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			GinkgoHelper()
			var zeroOutDataPV corev1.PersistentVolume
			zeroOutDataPV.SetName(MakeZeroOutPVName(backup))
			zeroOutDataPV.Spec.HostPath = &corev1.HostPathVolumeSource{Path: "/dummy"}
			zeroOutDataPV.Spec.StorageClassName = "manual"
			zeroOutDataPV.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
			zeroOutDataPV.Spec.Capacity = corev1.ResourceList(map[corev1.ResourceName]resource.Quantity{
				"storage": resource.MustParse("1Gi"),
			})
			err := k8sClient.Create(ctx, &zeroOutDataPV)
			Expect(err).NotTo(HaveOccurred())
		}
		expectAccessToObjectStorage := func(backup *mantlev1.MantleBackup) {
			prefix := fmt.Sprintf("%s-%s-", backup.GetName(), backup.GetAnnotations()[domain.AnnotRemoteUID])
			mockObjectStorage.EXPECT().Delete(gomock.Any(), gomock.Eq(prefix+"0.bin")).Return(nil)
			mockObjectStorage.EXPECT().Delete(gomock.Any(), gomock.Eq(prefix+"1.bin")).Return(nil)
			mockObjectStorage.EXPECT().Delete(gomock.Any(), gomock.Eq(prefix+"2.bin")).Return(nil)
			mockObjectStorage.EXPECT().Delete(gomock.Any(), gomock.Eq(prefix+"3.bin")).Return(nil)
			mockObjectStorage.EXPECT().Delete(gomock.Any(), gomock.Eq(prefix+"4.bin")).Return(nil)
		}
		checkZeroOutDataPVCDeleted := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			checkPVCDeleted(ctx, MakeZeroOutPVCName(backup))
		}
		checkZeroOutDataPVDeleted := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			var pv corev1.PersistentVolume
			err := k8sClient.Get(
				ctx,
				types.NamespacedName{Name: MakeZeroOutPVName(backup)},
				&pv,
			)
			Expect(err).NotTo(HaveOccurred())
			Expect(pv.GetDeletionTimestamp().IsZero()).To(BeFalse())
		}
		checkZeroOutAndImportJobsDeleted := func(ctx context.Context, backup *mantlev1.MantleBackup) {
			checkJobDeleted(ctx, MakeZeroOutJobName(backup))
			checkJobDeleted(ctx, MakeImportJobName(backup, 0))
		}

		It("should delete annotations, Jobs, PVs, PVCs, and exported data on the object storage", func(ctx SpecContext) {
			// Arrange
			// Create source MantleBackup
			source, err := createMantleBackupUsingDummyPVC(ctx, "source", ns)
			Expect(err).NotTo(HaveOccurred())
			source.SetAnnotations(map[string]string{
				annotDiffTo: "target",
			})
			err = k8sClient.Update(ctx, source)
			Expect(err).NotTo(HaveOccurred())
			err = createSnapshotForMantleBackupUsingDummyPVC(ctx, mbr.ceph, source, defaultTransferPartSize)
			Expect(err).NotTo(HaveOccurred())

			// Create target MantleBackup
			backup := createTargetBackup(ctx, "target", new("source"), new("uid"))

			// Create necessary resources
			createZeroOutAndImportJobs(ctx, backup)

			// Create zeroout PVC
			createZeroOutDataPVC(ctx, backup)

			// Create zeroout PV
			createZeroOutDataPV(ctx, backup)

			// Expect access to the mocked object storage
			expectAccessToObjectStorage(backup)

			// Perform secondaryCleanup
			res, err := mbr.secondaryCleanup(ctx, backup, true).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(reconcile.RequeueAfter()))
			finishForegroundDeletionOfJob(ctx, MakeZeroOutJobName(backup))
			finishForegroundDeletionOfJob(ctx, MakeImportJobName(backup, 0))

			res, err = mbr.secondaryCleanup(ctx, backup, true).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())

			// Check that sync-mode and diff-from annotations of the target MantleBackup are deleted
			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
			Expect(err).NotTo(HaveOccurred())
			_, ok := backup.GetAnnotations()[annotDiffFrom]
			Expect(ok).To(BeFalse())
			_, ok = backup.GetAnnotations()[annotSyncMode]
			Expect(ok).To(BeFalse())

			// Check that diff-to annotation of the source MantleBackup are deleted
			err = k8sClient.Get(ctx, types.NamespacedName{Name: source.GetName(), Namespace: source.GetNamespace()}, source)
			Expect(err).NotTo(HaveOccurred())
			_, ok = source.GetAnnotations()[annotDiffTo]
			Expect(ok).To(BeFalse())

			// Check that the Jobs are deleted
			checkZeroOutAndImportJobsDeleted(ctx, backup)

			// Check that PVC has deletionTimestamp
			checkZeroOutDataPVCDeleted(ctx, backup)

			// Check that PV has deletionTimestamp
			checkZeroOutDataPVDeleted(ctx, backup)
		})

		It("should work correctly if deletionTimestamp is set", func(ctx SpecContext) {
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())
			backup.SetAnnotations(map[string]string{
				domain.AnnotRemoteUID: "uid",
			})
			err = k8sClient.Update(ctx, backup)
			Expect(err).NotTo(HaveOccurred())
			err = createSnapshotForMantleBackupUsingDummyPVC(ctx, mbr.ceph, backup, defaultTransferPartSize)
			Expect(err).NotTo(HaveOccurred())

			err = k8sClient.Delete(ctx, backup)
			Expect(err).NotTo(HaveOccurred())

			// fetch the latest resourceVersion
			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
			Expect(err).NotTo(HaveOccurred())

			res, err := mbr.secondaryCleanup(ctx, backup, false).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
		})

		It("should not delete unrelated resources", func(ctx SpecContext) {
			// Arrange
			backup1 := createTargetBackup(ctx, "backup1", nil, new("uid"))
			createZeroOutAndImportJobs(ctx, backup1)
			createZeroOutDataPVC(ctx, backup1)
			createZeroOutDataPV(ctx, backup1)
			expectAccessToObjectStorage(backup1)
			backup2 := createTargetBackup(ctx, "backup2", nil, new("uid"))
			createZeroOutAndImportJobs(ctx, backup2)
			createZeroOutDataPVC(ctx, backup2)
			createZeroOutDataPV(ctx, backup2)
			// We don't expect access to the (mocked) object storage for backup2, so
			// let's NOT call mockObjectStorage.EXPECT() here.

			// Act
			res, err := mbr.secondaryCleanup(ctx, backup1, true).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(reconcile.RequeueAfter()))
			finishForegroundDeletionOfJob(ctx, MakeZeroOutJobName(backup1))
			finishForegroundDeletionOfJob(ctx, MakeImportJobName(backup1, 0))

			res, err = mbr.secondaryCleanup(ctx, backup1, true).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())

			// Assert
			// The resources for backup1 should be deleted.
			checkZeroOutAndImportJobsDeleted(ctx, backup1)
			checkZeroOutDataPVCDeleted(ctx, backup1)
			checkZeroOutDataPVDeleted(ctx, backup1)

			// The resources for backup2 should NOT be deleted.
			checkJobExists(ctx, MakeZeroOutJobName(backup2))
			checkJobExists(ctx, MakeImportJobName(backup2, 0))
			checkPVCExists(ctx, MakeZeroOutPVCName(backup2))

			// The PV for backup2 should not be deleted.
			var pv corev1.PersistentVolume
			err = k8sClient.Get(
				ctx,
				types.NamespacedName{Name: MakeZeroOutPVName(backup2)},
				&pv,
			)
			Expect(err).NotTo(HaveOccurred())
			Expect(pv.GetDeletionTimestamp().IsZero()).To(BeTrue())

			// the snapshot for backup2 should not be deleted.
			snaps, err := mbr.ceph.RBDSnapLs(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())
			index := slices.IndexFunc(snaps, func(snap ceph.RBDSnapshot) bool {
				return snap.Id == *backup2.Status.SnapID
			})
			Expect(index).NotTo(Equal(-1))
		})

		It("should stop unfinished zeroout/import Jobs by deleting them in the foreground, "+
			"and should release the lock only after all the Jobs are gone", func(ctx SpecContext) {
			// Arrange: a backup whose import is still incomplete (SnapshotCaptured
			// is false) and that is still holding the RBD lock startImport would
			// have taken.
			backup := createTargetBackup(ctx, "target", nil, new("uid"))
			err := mbr.ceph.RBDLockAdd(dummyPoolName, dummyImageName, string(backup.GetUID()))
			Expect(err).NotTo(HaveOccurred())

			// Simulate a running import Job for part 0.
			createJob(ctx, MakeImportJobName(backup, 0))
			var job batchv1.Job
			err = k8sClient.Get(
				ctx,
				types.NamespacedName{Name: MakeImportJobName(backup, 0), Namespace: nsController},
				&job,
			)
			Expect(err).NotTo(HaveOccurred())
			job.Status.Active = 1
			err = k8sClient.Status().Update(ctx, &job)
			Expect(err).NotTo(HaveOccurred())

			// Act: first cleanup
			res, err := mbr.secondaryCleanup(ctx, backup, false).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(reconcile.RequeueAfter()))

			// Assert
			locks, err := mbr.ceph.RBDLockLs(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())
			Expect(locks).To(HaveLen(1))
			checkJobBeingDeletedInForeground(ctx, MakeImportJobName(backup, 0))

			// Act: second cleanup
			finishForegroundDeletionOfJob(ctx, MakeImportJobName(backup, 0))
			res, err = mbr.secondaryCleanup(ctx, backup, false).ToCtrlResult()

			// Assert: the lock is released and the cleanup completes.
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
			locks, err = mbr.ceph.RBDLockLs(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())
			Expect(locks).To(BeEmpty())
		})

		It("should complete successfully without erroring when the RBD image no longer exists", func(ctx SpecContext) {
			// Arrange: a backup whose import is still incomplete, but whose
			// underlying RBD image is no longer present (e.g. the PVC was
			// deleted). The snapshot/part-size status fields are set directly,
			// without going through RBDSnapCreate, so that the image is never
			// registered in FakeRBD -- simulating that it is already gone.
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())
			backup.SetAnnotations(map[string]string{domain.AnnotRemoteUID: "uid"})
			err = k8sClient.Update(ctx, backup)
			Expect(err).NotTo(HaveOccurred())
			err = updateStatus(ctx, k8sClient, backup, func() error {
				snapID := 123
				snapSize := int64(testutil.FakeRBDSnapshotSize)
				backup.Status.SnapID = &snapID
				backup.Status.SnapSize = &snapSize
				backup.Status.TransferPartSize = &defaultTransferPartSize

				return nil
			})
			Expect(err).NotTo(HaveOccurred())

			// Act
			res, err := mbr.secondaryCleanup(ctx, backup, false).ToCtrlResult()

			// Assert: cleanup completes successfully; there is nothing to
			// unlock, and no attempt to contact a non-existent image blocks it.
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
		})

		It("should complete successfully when the diff origin no longer exists", func(ctx SpecContext) {
			// Arrange: "target" still has the diff-from annotation, but its diff
			// origin "source" is already gone. This happens when a previous
			// cleanup removed the diff-to annotation from "source" but failed to
			// update "target", and "source" was finalized in between.
			backup := createTargetBackup(ctx, "target", new("source"), new("uid"))

			// Act
			res, err := mbr.secondaryCleanup(ctx, backup, false).ToCtrlResult()

			// Assert: cleanup completes, and "target" no longer refers to "source".
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
			Expect(err).NotTo(HaveOccurred())
			Expect(backup.GetAnnotations()).NotTo(HaveKey(annotDiffFrom))
			Expect(backup.GetAnnotations()).NotTo(HaveKey(annotSyncMode))
		})
	})

	Context("deleteImportAndZeroOutJobsForeground", func() {
		DescribeTable("Job states",
			func(
				ctx SpecContext,
				setupJobs func(ctx SpecContext, backup *mantlev1.MantleBackup) []string,
			) {
				// Arrange
				backup := createTargetBackup(ctx, "target", nil, new("uid"))
				jobNames := setupJobs(ctx, backup)

				// Act
				remaining, result := mbr.deleteImportAndZeroOutJobsForeground(ctx, backup)

				// Assert: every existing Job is deleted in the foreground,
				// whatever its state, and is reported as remaining.
				_, err := result.ToCtrlResult()
				Expect(err).NotTo(HaveOccurred())
				Expect(remaining).To(Equal(len(jobNames) > 0))
				for _, jobName := range jobNames {
					checkJobBeingDeletedInForeground(ctx, jobName)
				}

				// Act: the Jobs are gone.
				for _, jobName := range jobNames {
					finishForegroundDeletionOfJob(ctx, jobName)
				}
				remaining, result = mbr.deleteImportAndZeroOutJobsForeground(ctx, backup)

				// Assert
				_, err = result.ToCtrlResult()
				Expect(err).NotTo(HaveOccurred())
				Expect(remaining).To(BeFalse())
			},
			Entry("no Job exists",
				func(ctx SpecContext, backup *mantlev1.MantleBackup) []string {
					return nil
				},
			),
			Entry("zeroout Job exists",
				func(ctx SpecContext, backup *mantlev1.MantleBackup) []string {
					createJob(ctx, MakeZeroOutJobName(backup))

					return []string{MakeZeroOutJobName(backup)}
				},
			),
			Entry("import Jobs of all the parts exist",
				func(ctx SpecContext, backup *mantlev1.MantleBackup) []string {
					numParts, result := mbr.getNumberOfParts(backup)
					_, err := result.ToCtrlResult()
					Expect(err).NotTo(HaveOccurred())
					Expect(numParts).To(BeNumerically(">", 1))

					jobNames := make([]string, 0, numParts)
					for partNum := range numParts {
						createJob(ctx, MakeImportJobName(backup, partNum))
						jobNames = append(jobNames, MakeImportJobName(backup, partNum))
					}

					return jobNames
				},
			),
		)
	})

	Context("finalizeSecondary", func() {
		It("should delete the RBD snapshot even if the target PVC is not found", func(ctx SpecContext) {
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())

			By("creating a snapshot with the backup's name")
			err = mbr.ceph.RBDSnapCreate(dummyPoolName, dummyImageName, backup.Name)
			Expect(err).NotTo(HaveOccurred())

			By("finalizing the backup with the target PVC not found")
			_, err = mbr.finalizeSecondary(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			By("checking that the RBD snapshot is removed")
			snaps, err := mbr.ceph.RBDSnapLs(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())
			index := slices.IndexFunc(snaps, func(snap ceph.RBDSnapshot) bool {
				return snap.Name == backup.Name
			})
			Expect(index).To(Equal(-1))
		})

		It("should release the lock, delete resources, remove the finalizer, "+
			"and let a subsequent backup take the lock", func(ctx SpecContext) {
			// Arrange: a previously fully-completed secondary backup ("source"),
			// used as the diff origin.
			source, err := createMantleBackupUsingDummyPVC(ctx, "source", ns)
			Expect(err).NotTo(HaveOccurred())
			err = createSnapshotForMantleBackupUsingDummyPVC(ctx, mbr.ceph, source, defaultTransferPartSize)
			Expect(err).NotTo(HaveOccurred())

			// Arrange: "target" -- a secondary backup whose import is still
			// incomplete (SnapshotCaptured is false) and that is still holding
			// the RBD lock startImport would have taken.
			target := createTargetBackup(ctx, "target", new("source"), new("uid"))
			err = mbr.ceph.RBDLockAdd(dummyPoolName, dummyImageName, string(target.GetUID()))
			Expect(err).NotTo(HaveOccurred())
			// Part 0 has already completed; no Job for any later part exists
			// yet, simulating a transfer that is genuinely incomplete but has
			// nothing left actively running at the moment it gets deleted.
			createJob(ctx, MakeImportJobName(target, 0))
			completeJob(ctx, nsController, MakeImportJobName(target, 0))

			// Act: delete "target" while its import is still incomplete.
			err = k8sClient.Delete(ctx, target)
			Expect(err).NotTo(HaveOccurred())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: target.GetName(), Namespace: target.GetNamespace()}, target)
			Expect(err).NotTo(HaveOccurred())

			res, err := mbr.finalizeSecondary(ctx, target).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(reconcile.RequeueAfter()))
			finishForegroundDeletionOfJob(ctx, MakeImportJobName(target, 0))
			res, err = mbr.finalizeSecondary(ctx, target).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())

			// Assert: the lock is released, the import Job is deleted, and
			// "target" itself is fully gone (finalizer removed).
			locks, err := mbr.ceph.RBDLockLs(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())
			Expect(locks).To(BeEmpty())
			checkJobDeleted(ctx, MakeImportJobName(target, 0))

			err = k8sClient.Get(
				ctx,
				types.NamespacedName{Name: target.GetName(), Namespace: target.GetNamespace()},
				&mantlev1.MantleBackup{},
			)
			Expect(err).To(HaveOccurred())
			Expect(aerrors.IsNotFound(err)).To(BeTrue())

			// Assert: a subsequent backup targeting the same volume can now
			// successfully take the lock -- i.e. it is not permanently stuck
			// behind the lock "target" would otherwise have stranded forever.
			next := createTargetBackup(ctx, "next", new("source"), new("uid"))
			locked, rr := mbr.lockVolume(ctx, dummyPoolName, dummyImageName, string(next.GetUID()))
			_, err = rr.ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})

		It("should keep protecting the diff origin until the import Jobs are gone, "+
			"even if the diff origin is being deleted", func(ctx SpecContext) {
			getMB := func(name string) *mantlev1.MantleBackup {
				GinkgoHelper()
				var mb mantlev1.MantleBackup
				err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &mb)
				Expect(err).NotTo(HaveOccurred())

				return &mb
			}
			expectMBNotFound := func(name string) {
				GinkgoHelper()
				err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &mantlev1.MantleBackup{})
				Expect(aerrors.IsNotFound(err)).To(BeTrue())
			}

			// Arrange: "source" is the diff origin of "target", and is being
			// deleted (e.g. it has expired). Its diff-to annotation keeps it
			// from being finalized.
			source, err := createMantleBackupUsingDummyPVC(ctx, "source", ns)
			Expect(err).NotTo(HaveOccurred())
			source.SetAnnotations(map[string]string{annotDiffTo: "target"})
			err = k8sClient.Update(ctx, source)
			Expect(err).NotTo(HaveOccurred())
			err = createSnapshotForMantleBackupUsingDummyPVC(ctx, mbr.ceph, source, defaultTransferPartSize)
			Expect(err).NotTo(HaveOccurred())
			err = k8sClient.Delete(ctx, source)
			Expect(err).NotTo(HaveOccurred())

			// Arrange: "target" is being deleted while its import Job, which
			// applies the diff from "source", has not finished yet.
			target := createTargetBackup(ctx, "target", new("source"), new("uid"))
			createJob(ctx, MakeImportJobName(target, 0))
			err = k8sClient.Delete(ctx, target)
			Expect(err).NotTo(HaveOccurred())

			// Act
			res, err := mbr.finalizeSecondary(ctx, getMB("target")).ToCtrlResult()

			// Assert: "target" waits for the import Job.
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(reconcile.RequeueAfter()))

			// Act: "source" is reconciled while "target" is waiting.
			res, err = mbr.finalizeSecondary(ctx, getMB("source")).ToCtrlResult()

			// Assert: "source" is still protected by its diff-to annotation.
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
			source = getMB("source")
			Expect(source.GetAnnotations()).To(HaveKeyWithValue(annotDiffTo, "target"))
			Expect(controllerutil.ContainsFinalizer(source, MantleBackupFinalizerName)).To(BeTrue())

			// Act: the import Job is gone, and "target" is reconciled again.
			finishForegroundDeletionOfJob(ctx, MakeImportJobName(target, 0))
			res, err = mbr.finalizeSecondary(ctx, getMB("target")).ToCtrlResult()

			// Assert: "target" is finalized, and "source" is no longer protected.
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
			expectMBNotFound("target")
			Expect(getMB("source").GetAnnotations()).NotTo(HaveKey(annotDiffTo))

			// Act
			res, err = mbr.finalizeSecondary(ctx, getMB("source")).ToCtrlResult()

			// Assert: "source" can now be finalized.
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())
			expectMBNotFound("source")
		})

		It("should delete the leftover Jobs but not touch the lock "+
			"once the backup already finished importing", func(ctx SpecContext) {
			// Arrange: a backup whose import already completed normally
			// (SnapshotCaptured=true), meaning startImport already released
			// the lock on its own. The zeroout Job and the import Job of the
			// last completed part are left in place, as they are after a
			// normal import.
			backup := createTargetBackup(ctx, "target", nil, new("uid"))
			err := updateStatus(ctx, k8sClient, backup, func() error {
				meta.SetStatusCondition(&backup.Status.Conditions, metav1.Condition{
					Type:   mantlev1.BackupConditionSnapshotCaptured,
					Status: metav1.ConditionTrue,
					Reason: mantlev1.ConditionReasonSnapshotCapturedNoProblem,
				})

				return nil
			})
			Expect(err).NotTo(HaveOccurred())
			for _, jobName := range []string{MakeZeroOutJobName(backup), MakeImportJobName(backup, 0)} {
				createJob(ctx, jobName)
				completeJob(ctx, nsController, jobName)
			}

			// Arrange: a lock with the UID of the backup is left only to
			// prove that finalizeSecondary doesn't touch the lock.
			err = mbr.ceph.RBDLockAdd(dummyPoolName, dummyImageName, string(backup.GetUID()))
			Expect(err).NotTo(HaveOccurred())

			err = k8sClient.Delete(ctx, backup)
			Expect(err).NotTo(HaveOccurred())
			err = k8sClient.Get(ctx, types.NamespacedName{Name: backup.GetName(), Namespace: backup.GetNamespace()}, backup)
			Expect(err).NotTo(HaveOccurred())

			// Act
			res, err := mbr.finalizeSecondary(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(Equal(reconcile.RequeueAfter()))
			finishForegroundDeletionOfJob(ctx, MakeZeroOutJobName(backup))
			finishForegroundDeletionOfJob(ctx, MakeImportJobName(backup, 0))
			res, err = mbr.finalizeSecondary(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(res.IsZero()).To(BeTrue())

			// Assert: finalize completes without touching the lock.
			locks, err := mbr.ceph.RBDLockLs(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())
			Expect(locks).To(HaveLen(1))
			Expect(locks[0].LockID).To(Equal(string(backup.GetUID())))
		})
	})

	Context("finalizeStandalone", func() {
		It("should delete the RBD snapshot when only PVManifest is persisted (SnapID not yet saved)", func(ctx SpecContext) {
			// This test simulates a controller crash that occurs after createRBDSnapshot
			// succeeds but before the second updateStatus (which saves SnapID) completes.
			// In that state, PVManifest is already persisted (it is saved in the first
			// updateStatus, before snapshot creation) but IsSnapshotCaptured() returns
			// false because SnapID is absent.
			//
			// finalizeStandalone must be able to locate and remove the orphaned snapshot
			// using PVManifest, ensuring no Ceph storage leak on MantleBackup deletion.
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())
			// createMantleBackupUsingDummyPVC sets PVManifest but not SnapID,
			// which exactly matches the crash state described above.

			By("creating a snapshot with the backup's name as provisionRBDSnapshot would have done")
			err = mbr.ceph.RBDSnapCreate(dummyPoolName, dummyImageName, backup.Name)
			Expect(err).NotTo(HaveOccurred())

			By("finalizing the backup")
			_, err = mbr.finalizeStandalone(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			By("checking that the orphaned RBD snapshot is removed via PVManifest")
			snaps, err := mbr.ceph.RBDSnapLs(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())
			index := slices.IndexFunc(snaps, func(snap ceph.RBDSnapshot) bool {
				return snap.Name == backup.Name
			})
			Expect(index).To(Equal(-1))
		})

		It("should delete the RBD snapshot even if the image is moved to trash", func(ctx SpecContext) {
			// Simulates the case where the CSI driver has trash-moved the image backing
			// the PVC (rbd trash mv, which succeeds even with snapshots) after PVC deletion
			// with Delete reclaim policy. The snapshot still exists inside the trashed image
			// and must be removed so that no Ceph storage leaks.
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())

			By("creating a snapshot and then moving the image to trash")
			err = mbr.ceph.RBDSnapCreate(dummyPoolName, dummyImageName, backup.Name)
			Expect(err).NotTo(HaveOccurred())
			err = mbr.ceph.RBDTrashMv(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())

			By("finalizing the backup")
			_, err = mbr.finalizeStandalone(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			By("checking that the RBD snapshot is removed from the trashed image")
			trashItems, err := mbr.ceph.RBDTrashLs(dummyPoolName)
			Expect(err).NotTo(HaveOccurred())
			Expect(trashItems).To(HaveLen(1))
			snaps, err := mbr.ceph.RBDSnapLsByID(dummyPoolName, trashItems[0].ID)
			Expect(err).NotTo(HaveOccurred())
			Expect(slices.IndexFunc(snaps, func(snap ceph.RBDSnapshot) bool {
				return snap.Name == backup.Name
			})).To(Equal(-1))
		})

		It("should succeed when the image does not exist in either active images or trash", func(ctx SpecContext) {
			// Simulates the case where the image has been fully purged from Ceph (e.g.,
			// removed from trash after the snapshot was already deleted by a prior
			// reconcile). finalizeStandalone must treat this as already cleaned up and
			// not return an error.
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())
			// No RBDSnapCreate: the image is not registered in Ceph at all.

			By("finalizing the backup with no image or snapshot present in Ceph")
			_, err = mbr.finalizeStandalone(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
		})

		It("should succeed when the snapshot has already been removed (idempotency)", func(ctx SpecContext) {
			// Simulates an idempotent re-run: a previous reconcile already removed the
			// snapshot but the finalizer was not yet removed (e.g., the controller crashed
			// after snapshot deletion but before updating the MantleBackup status).
			// finalizeStandalone must detect via RBDSnapLsByID that the snapshot is gone
			// and not return an error.
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())

			By("creating and then immediately removing the snapshot")
			err = mbr.ceph.RBDSnapCreate(dummyPoolName, dummyImageName, backup.Name)
			Expect(err).NotTo(HaveOccurred())
			info, err := mbr.ceph.RBDInfo(dummyPoolName, dummyImageName)
			Expect(err).NotTo(HaveOccurred())
			err = mbr.ceph.RBDSnapRm(dummyPoolName, info.ID, backup.Name)
			Expect(err).NotTo(HaveOccurred())

			By("finalizing the backup after the snapshot is already gone")
			_, err = mbr.finalizeStandalone(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
		})

		It("should delete the backup_exported_diff_size_bytes metric", func(ctx SpecContext) {
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())

			labels := map[string]string{
				"persistentvolumeclaim": backup.Spec.PVC,
				"resource_namespace":    backup.GetNamespace(),
				"mantlebackup":          backup.GetName(),
			}

			By("setting the metric for the backup")
			metrics.BackupExportedDiffSizeBytes.With(labels).Set(1)
			_, found := gatherGaugeValue("mantle_backup_exported_diff_size_bytes", labels)
			Expect(found).To(BeTrue())

			By("finalizing the backup")
			_, err = mbr.finalizeStandalone(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			By("checking the metric series is removed")
			_, found = gatherGaugeValue("mantle_backup_exported_diff_size_bytes", labels)
			Expect(found).To(BeFalse())
		})
	})

	Context("reconcileZeroOutJob", func() {
		It("should NOT create anything in an incremental backup", func(ctx SpecContext) {
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())
			backup.SetAnnotations(map[string]string{
				annotDiffFrom:         "source",
				annotSyncMode:         syncModeIncremental,
				domain.AnnotRemoteUID: "uid",
			})
			err = k8sClient.Update(ctx, backup)
			Expect(err).NotTo(HaveOccurred())

			result, err := mbr.reconcileZeroOutJob(ctx, backup, &snapshotTarget{}).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())

			var pv corev1.PersistentVolume
			err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeZeroOutPVName(backup)}, &pv)
			Expect(err).To(HaveOccurred())
			Expect(aerrors.IsNotFound(err)).To(BeTrue())

			var pvc corev1.PersistentVolume
			err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeZeroOutPVCName(backup), Namespace: nsController}, &pvc)
			Expect(err).To(HaveOccurred())
			Expect(aerrors.IsNotFound(err)).To(BeTrue())

			var job batchv1.Job
			err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeZeroOutJobName(backup), Namespace: nsController}, &job)
			Expect(err).To(HaveOccurred())
			Expect(aerrors.IsNotFound(err)).To(BeTrue())
		})

		It("should create a PV, PVC, and Job, requeue, and complete in a full backup", func(ctx SpecContext) {
			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())
			backup.SetAnnotations(map[string]string{
				annotSyncMode: syncModeFull,
			})
			err = k8sClient.Update(ctx, backup)
			Expect(err).NotTo(HaveOccurred())

			pvCapacity := corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse("1Gi"),
			}
			pvDriver := "test-pv-driver"
			pvNodeStageSecretRef := corev1.SecretReference{
				Name:      "test-pv-nssr-name",
				Namespace: "test-pv-nssr-ns",
			}
			pvClusterID := "test-pv-cluster-id"
			pvImageFeatures := "test-pv-image-features"
			pvImageFormat := "test-pv-image-format"
			pvPool := "test-pv-pool"
			pvImageName := "test-pv-image-name"
			pvcResources := corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			}
			snapshotTarget := &snapshotTarget{
				pvc: &corev1.PersistentVolumeClaim{
					Spec: corev1.PersistentVolumeClaimSpec{
						Resources: pvcResources,
					},
				},
				pv: &corev1.PersistentVolume{
					Spec: corev1.PersistentVolumeSpec{
						Capacity: pvCapacity,
						PersistentVolumeSource: corev1.PersistentVolumeSource{
							CSI: &corev1.CSIPersistentVolumeSource{
								Driver:             pvDriver,
								NodeStageSecretRef: &pvNodeStageSecretRef,
								VolumeAttributes: map[string]string{
									"clusterID":     pvClusterID,
									"imageFeatures": pvImageFeatures,
									"imageFormat":   pvImageFormat,
									"pool":          pvPool,
									"imageName":     pvImageName,
								},
							},
						},
					},
				},
				imageName: pvImageName,
				poolName:  "poolName",
			}

			// The first call to reconcileZeroOutJob should create a PV, PVC, and Job, and requeue.
			result, err := mbr.reconcileZeroOutJob(ctx, backup, snapshotTarget).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).NotTo(BeZero())

			var pv corev1.PersistentVolume
			err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeZeroOutPVName(backup)}, &pv)
			Expect(err).NotTo(HaveOccurred())
			Expect(pv.GetLabels()["app.kubernetes.io/name"]).To(Equal(labelAppNameValue))
			Expect(pv.GetLabels()["app.kubernetes.io/component"]).To(Equal(labelComponentZeroOutVolume))
			Expect(pv.Spec).To(Equal(corev1.PersistentVolumeSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Capacity:    pvCapacity,
				ClaimRef: &corev1.ObjectReference{
					Namespace: resMgr.ClusterID,
					Name:      MakeZeroOutPVName(backup),
				},
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					CSI: &corev1.CSIPersistentVolumeSource{
						Driver:             pvDriver,
						NodeStageSecretRef: &pvNodeStageSecretRef,
						VolumeAttributes: map[string]string{
							"clusterID":     pvClusterID,
							"imageFeatures": pvImageFeatures,
							"imageFormat":   pvImageFormat,
							"pool":          pvPool,
							"staticVolume":  "true",
						},
						VolumeHandle: pvImageName,
					},
				},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				StorageClassName:              "",
				VolumeMode:                    new(corev1.PersistentVolumeBlock),
			}))

			var pvc corev1.PersistentVolumeClaim
			err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeZeroOutPVName(backup), Namespace: nsController}, &pvc)
			Expect(err).NotTo(HaveOccurred())
			Expect(pvc.GetLabels()["app.kubernetes.io/name"]).To(Equal(labelAppNameValue))
			Expect(pvc.GetLabels()["app.kubernetes.io/component"]).To(Equal(labelComponentZeroOutVolume))
			Expect(pvc.Spec).To(Equal(corev1.PersistentVolumeClaimSpec{
				AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:        pvcResources,
				StorageClassName: new(""),
				VolumeMode:       new(corev1.PersistentVolumeBlock),
				VolumeName:       MakeZeroOutPVName(backup),
			}))

			var job batchv1.Job
			err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeZeroOutJobName(backup), Namespace: nsController}, &job)
			Expect(err).NotTo(HaveOccurred())
			Expect(job.GetLabels()["app.kubernetes.io/name"]).To(Equal(labelAppNameValue))
			Expect(job.GetLabels()["app.kubernetes.io/component"]).To(Equal(labelComponentZeroOutJob))
			Expect(job.Spec.BackoffLimit).To(Equal(new(int32(65535))))
			Expect(job.Spec.Template.Spec.Containers).To(HaveLen(1))
			// ignore fields set by the system
			container := job.Spec.Template.Spec.Containers[0].DeepCopy()
			container.TerminationMessagePath = ""
			container.TerminationMessagePolicy = ""
			Expect(*container).To(Equal(corev1.Container{
				Name: "zeroout",
				Command: []string{
					"/bin/bash",
					"-c",
					`
set -e
blkdiscard -z /dev/zeroout-rbd
`,
				},
				Image:           mbr.podImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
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
			}))
			Expect(job.Spec.Template.Spec.RestartPolicy).To(Equal(corev1.RestartPolicyOnFailure))
			Expect(job.Spec.Template.Spec.Volumes).To(HaveLen(1))
			Expect(job.Spec.Template.Spec.Volumes[0]).To(Equal(corev1.Volume{
				Name: "zeroout-rbd",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: MakeZeroOutPVCName(backup),
					},
				},
			}))

			// Make the Job completed
			completeJob(ctx, job.GetNamespace(), job.GetName())

			// A call to reconcileZeroOutJob should NOT requeue after the Job completed
			result, err = mbr.reconcileZeroOutJob(ctx, backup, snapshotTarget).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(BeZero())
		})
	})

	Context("createOrUpdateZeroOutJob", func() {
		It("should set the specified labels to the Pod of the zeroout Job", func(ctx SpecContext) {
			mbr.jobPodLabels = map[string]string{testJobPodLabelKey: testJobPodLabelValue}

			backup, err := createMantleBackupUsingDummyPVC(ctx, "target", ns)
			Expect(err).NotTo(HaveOccurred())

			_, err = mbr.createOrUpdateZeroOutJob(ctx, backup).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			var job batchv1.Job
			err = k8sClient.Get(ctx,
				types.NamespacedName{Name: MakeZeroOutJobName(backup), Namespace: nsController}, &job)
			Expect(err).NotTo(HaveOccurred())
			Expect(job.Spec.Template.Labels).To(HaveKeyWithValue(testJobPodLabelKey, testJobPodLabelValue))
		})
	})

	Context("handleCompletedImportJobs", func() {
		DescribeTable(
			"Deletion of completed import Jobs",
			func(ctx SpecContext, backupTransferPartSize int64, numOfParts int) {
				createImportJob := func(backup *mantlev1.MantleBackup, partNum int) *batchv1.Job {
					job := batchv1.Job{
						ObjectMeta: metav1.ObjectMeta{
							Name:      MakeImportJobName(backup, partNum),
							Namespace: nsController,
							Labels: map[string]string{
								"app.kubernetes.io/name":      labelAppNameValue,
								"app.kubernetes.io/component": labelComponentImportJob,
							},
						},
						Spec: batchv1.JobSpec{
							Template: corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									RestartPolicy: corev1.RestartPolicyOnFailure,
									Containers: []corev1.Container{
										{
											Name:  "dummy",
											Image: "dummy",
										},
									},
								},
							},
						},
					}
					err := k8sClient.Create(ctx, &job)
					Expect(err).NotTo(HaveOccurred())

					return &job
				}

				// Create two MantleBackups
				backup1, err := createMantleBackupUsingDummyPVC(ctx, "target1", ns)
				Expect(err).NotTo(HaveOccurred())
				backup2, err := createMantleBackupUsingDummyPVC(ctx, "target2", ns)
				Expect(err).NotTo(HaveOccurred())

				// Emulate the reconciler; create an import Job for each MantleBackup.
				job1 := createImportJob(backup1, 0)
				_ = createImportJob(backup2, 0)

				// Make the import Job for MantleBackup1 Completed.
				completeJob(ctx, job1.GetNamespace(), job1.GetName())

				// Call handleCompletedImportJobs for MantleBackup1.
				largestCompletedPartNum, rr := mbr.handleCompletedImportJobs(ctx, backup1)
				_, err = rr.ToCtrlResult()
				Expect(err).NotTo(HaveOccurred())
				Expect(largestCompletedPartNum).To(Equal(0))

				// The import Job for MantleBackup1 should NOT be deleted because it's the latest.
				Consistently(ctx, func(g Gomega, ctx SpecContext) {
					var job batchv1.Job
					err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeImportJobName(backup1, 0), Namespace: nsController}, &job)
					Expect(err).NotTo(HaveOccurred())
				}, "3s", "1s").Should(Succeed())

				// Create a new import Job for part number 2 of MantleBackup1, and make it Completed.
				job2 := createImportJob(backup1, 1)
				completeJob(ctx, job2.GetNamespace(), job2.GetName())

				// Call handleCompletedImportJobs for MantleBackup1.
				largestCompletedPartNum, rr = mbr.handleCompletedImportJobs(ctx, backup1)
				_, err = rr.ToCtrlResult()
				Expect(err).NotTo(HaveOccurred())
				Expect(largestCompletedPartNum).To(Equal(1))

				// Now the import Job for part number 1 of MantleBackup1 should be deleted.
				Eventually(ctx, func(g Gomega, ctx SpecContext) {
					var job batchv1.Job
					err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeImportJobName(backup1, 0), Namespace: nsController}, &job)
					Expect(err).To(HaveOccurred())
					Expect(aerrors.IsNotFound(err)).To(BeTrue())
				}).Should(Succeed())

				// The import Job for MantleBackup2 should NOT be deleted.
				Consistently(ctx, func(g Gomega, ctx SpecContext) {
					var job batchv1.Job
					err = k8sClient.Get(ctx, types.NamespacedName{Name: MakeImportJobName(backup2, 0), Namespace: nsController}, &job)
					Expect(err).NotTo(HaveOccurred())
				}, "3s", "1s").Should(Succeed())
			},
			Entry("snap size < transfer part size", int64(testutil.FakeRBDSnapshotSize)+1, 1),
			Entry("snap size = transfer part size", int64(testutil.FakeRBDSnapshotSize), 1),
			Entry("snap size > transfer part size", int64(testutil.FakeRBDSnapshotSize-1), 2),
		)
	})
})

var _ = Describe("MantleBackupReconciler", func() {
	Context("lockVolume", func() {
		var reconciler *MantleBackupReconciler
		var cephCmd *testutil.FakeRBD

		lock := func(ctx context.Context, poolName, imageName, lockID string, rbdErr error) (bool, error) {
			cephCmd.SetError(rbdErr)
			defer cephCmd.SetError(nil)

			locked, rr := reconciler.lockVolume(ctx, poolName, imageName, lockID)
			_, err := rr.ToCtrlResult()
			if err != nil {
				return locked, err
			}
			// Check if the lock with lockID exists
			locks, err := cephCmd.RBDLockLs(poolName, imageName)
			if err != nil {
				return locked, err
			}
			lockExists := false
			for _, lock := range locks {
				if lock.LockID == lockID {
					lockExists = true

					break
				}
			}
			Expect(locked).To(Equal(lockExists))

			return locked, nil
		}

		It("setup", func(ctx SpecContext) {
			reconciler = NewMantleBackupReconciler(nil, nil, "", "", nil, nil, "", "", nil, nil, resource.Quantity{}, nil)
			cephCmd = testutil.NewFakeRBD()
			reconciler.ceph = cephCmd
		})

		It("lock a volume successfully", func(ctx SpecContext) {
			locked, err := lock(ctx, "pool", "image1", "lock1", nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})
		It("lock a volume that is already locked by the same lockID", func(ctx SpecContext) {
			locked, err := lock(ctx, "pool", "image1", "lock1", nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})
		It("fail to lock a volume that is already locked by a different lockID", func(ctx SpecContext) {
			locked, err := lock(ctx, "pool", "image1", "lock2", nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeFalse())
		})
		It("lock a different volume successfully", func(ctx SpecContext) {
			locked, err := lock(ctx, "pool", "image2", "lock1", nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})
		It("error when rbd lock ls fails", func(ctx SpecContext) {
			locked, err := lock(ctx, "pool", "image1", "lock1", errors.New("rbd lock ls error"))
			Expect(err).To(HaveOccurred())
			Expect(locked).To(BeFalse())
		})
	})

	Context("unlockVolume", func() {
		var reconciler *MantleBackupReconciler
		var cephCmd *testutil.FakeRBD

		It("setup", func(ctx SpecContext) {
			reconciler = NewMantleBackupReconciler(nil, nil, "", "", nil, nil, "", "", nil, nil, resource.Quantity{}, nil)
			cephCmd = testutil.NewFakeRBD()
			reconciler.ceph = cephCmd
		})

		It("locks a volume", func(ctx SpecContext) {
			locked, rr := reconciler.lockVolume(ctx, "pool", "image", "lock1")
			_, err := rr.ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())
		})

		DescribeTable("", func(
			ctx SpecContext,
			poolName, imageName, lockID string, rbdErr error,
			expectErr bool,
		) {
			cephCmd.SetError(rbdErr)
			defer cephCmd.SetError(nil)

			_, err := reconciler.unlockVolume(ctx, poolName, imageName, lockID).ToCtrlResult()
			if expectErr {
				Expect(err).To(HaveOccurred())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}
			// Check if the lock is removed
			locks, err := cephCmd.RBDLockLs(poolName, imageName)
			if expectErr {
				Expect(err).To(HaveOccurred())
			} else {
				Expect(err).NotTo(HaveOccurred())
				for _, l := range locks {
					Expect(l.LockID).NotTo(Equal(lockID))
				}
			}
		},
			Entry("unlock a volume successfully",
				"pool", "image", "lock1", nil,
				false),
			Entry("unlock the same volume again (no-op)",
				"pool", "image", "lock1", nil,
				false),
			Entry("error when rbd unlock fails",
				"pool", "image", "lock1", errors.New("rbd unlock error"),
				true),
		)
	})

	Context("verify", func() {
		podImage := "test-mantle-backup-pod-image"
		var podNamespace string
		var mgrUtil testutil.ManagerUtil
		var reconciler *MantleBackupReconciler
		var ns string
		var backupSuccess *mantlev1.MantleBackup // for successful verification
		var backupFail *mantlev1.MantleBackup    // for failed verification
		var pv *corev1.PersistentVolume
		var pvc *corev1.PersistentVolumeClaim

		checkPV := func(ctx context.Context, backup *mantlev1.MantleBackup, pvSrc *corev1.PersistentVolume) {
			GinkgoHelper()
			var pv corev1.PersistentVolume
			err := k8sClient.Get(ctx, types.NamespacedName{
				Name: MakeVerifyPVName(backup),
			}, &pv)
			Expect(err).NotTo(HaveOccurred())

			Expect(pv.GetLabels()["app.kubernetes.io/name"]).To(Equal(labelAppNameValue))
			Expect(pv.GetLabels()["app.kubernetes.io/component"]).To(Equal(labelComponentVerifyVolume))
			Expect(pv.Spec).To(Equal(corev1.PersistentVolumeSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Capacity:    pvSrc.Spec.Capacity,
				ClaimRef: &corev1.ObjectReference{
					Namespace: resMgr.ClusterID,
					Name:      MakeVerifyPVCName(backup),
				},
				PersistentVolumeSource: corev1.PersistentVolumeSource{
					CSI: &corev1.CSIPersistentVolumeSource{
						Driver:             pvSrc.Spec.CSI.Driver,
						NodeStageSecretRef: pvSrc.Spec.CSI.NodeStageSecretRef,
						VolumeAttributes: map[string]string{
							"clusterID":     pvSrc.Spec.CSI.VolumeAttributes["clusterID"],
							"imageFeatures": pvSrc.Spec.CSI.VolumeAttributes["imageFeatures"] + ",deep-flatten",
							"imageFormat":   pvSrc.Spec.CSI.VolumeAttributes["imageFormat"],
							"pool":          pvSrc.Spec.CSI.VolumeAttributes["pool"],
							"staticVolume":  "true",
						},
						VolumeHandle: MakeVerifyImageName(backup),
					},
				},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				VolumeMode:                    new(corev1.PersistentVolumeBlock),
				StorageClassName:              "",
			}))
		}

		checkPVC := func(ctx context.Context, backup *mantlev1.MantleBackup, pvcSrc *corev1.PersistentVolumeClaim) {
			GinkgoHelper()
			var pvc corev1.PersistentVolumeClaim
			err := k8sClient.Get(ctx, types.NamespacedName{
				Name:      MakeVerifyPVCName(backup),
				Namespace: podNamespace,
			}, &pvc)
			Expect(err).NotTo(HaveOccurred())

			Expect(pvc.GetLabels()["app.kubernetes.io/name"]).To(Equal(labelAppNameValue))
			Expect(pvc.GetLabels()["app.kubernetes.io/component"]).To(Equal(labelComponentVerifyVolume))
			Expect(pvc.Spec).To(Equal(corev1.PersistentVolumeClaimSpec{
				AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:        pvcSrc.Spec.Resources,
				StorageClassName: new(""),
				VolumeMode:       new(corev1.PersistentVolumeBlock),
				VolumeName:       MakeVerifyPVName(backup),
			}))
		}

		checkJobSpec := func(ctx context.Context, backup *mantlev1.MantleBackup) *batchv1.Job {
			GinkgoHelper()
			var job batchv1.Job
			err := k8sClient.Get(ctx, types.NamespacedName{
				Name:      MakeVerifyJobName(backup),
				Namespace: podNamespace,
			}, &job)
			Expect(err).NotTo(HaveOccurred())

			Expect(job.GetLabels()["app.kubernetes.io/name"]).To(Equal(labelAppNameValue))
			Expect(job.GetLabels()["app.kubernetes.io/component"]).To(Equal(labelComponentVerifyJob))
			Expect(job.Spec.BackoffLimit).To(Equal(new(int32(65535))))
			Expect(job.Spec.Template.Spec.Containers).To(HaveLen(1))
			// ignore fields set by the system
			container := job.Spec.Template.Spec.Containers[0].DeepCopy()
			container.TerminationMessagePath = ""
			container.TerminationMessagePolicy = ""
			Expect(*container).To(Equal(corev1.Container{
				Name: "verify",
				Command: []string{
					"/bin/bash",
					"-c",
					`
set -eux -o pipefail
/usr/sbin/e2fsck -y -E journal_only /dev/verify-rbd || true
/usr/sbin/e2fsck -fnv /dev/verify-rbd
`,
				},
				Image:           podImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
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
			}))
			Expect(job.Spec.Template.Spec.RestartPolicy).To(Equal(corev1.RestartPolicyNever))
			Expect(job.Spec.Template.Spec.Volumes).To(HaveLen(1))
			Expect(job.Spec.Template.Spec.Volumes[0]).To(Equal(corev1.Volume{
				Name: "verify-rbd",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: MakeVerifyPVCName(backup),
					},
				},
			}))
			Expect(job.Spec.PodFailurePolicy).To(Equal(&batchv1.PodFailurePolicy{
				Rules: []batchv1.PodFailurePolicyRule{
					{
						Action: batchv1.PodFailurePolicyActionFailJob,
						OnExitCodes: &batchv1.PodFailurePolicyOnExitCodesRequirement{
							ContainerName: new("verify"),
							Operator:      batchv1.PodFailurePolicyOnExitCodesOpIn,
							Values: []int32{
								1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
								16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
							},
						},
					},
				},
			},
			))

			return &job
		}

		getVerifyCondition := func(ctx context.Context, backup *mantlev1.MantleBackup) *metav1.ConditionStatus {
			GinkgoHelper()

			var currentBackup mantlev1.MantleBackup
			err := k8sClient.Get(ctx, types.NamespacedName{
				Name:      backup.GetName(),
				Namespace: backup.GetNamespace(),
			}, &currentBackup)
			Expect(err).NotTo(HaveOccurred())

			for _, cond := range currentBackup.Status.Conditions {
				if cond.Type == mantlev1.BackupConditionVerified {
					return &cond.Status
				}
			}

			return nil
		}

		It("setup", func(ctx SpecContext) {
			podNamespace = resMgr.ClusterID
			mgrUtil = testutil.NewManagerUtil(context.Background(), cfg, scheme.Scheme)
			reconciler = NewMantleBackupReconciler(
				mgrUtil.GetManager().GetClient(),
				mgrUtil.GetManager().GetScheme(),
				podNamespace,
				"",  // unused
				nil, // unused
				nil, // unused
				podImage,
				"",                  // unused
				nil,                 // unused
				nil,                 // unused
				resource.Quantity{}, // unused
				nil,
			)
			reconciler.ceph = testutil.NewFakeRBD()
			// Don't execute reconciler by manager since we want to call verify method directly.
			// err := reconciler.SetupWithManager(mgrUtil.GetManager())
			// Expect(err).NotTo(HaveOccurred())
			mgrUtil.Start()
		})

		It("creates resources", func(ctx SpecContext) {
			var err error
			ns = resMgr.CreateNamespace()
			pv, pvc, err = resMgr.CreateUniquePVAndPVC(ctx, ns)
			Expect(err).NotTo(HaveOccurred())
			backupSuccess, err = resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())
			backupFail, err = resMgr.CreateUniqueBackupFor(ctx, pvc)
			Expect(err).NotTo(HaveOccurred())

			// Indicates a backup has been taken
			pvcJson, err := json.Marshal(pvc)
			Expect(err).NotTo(HaveOccurred())
			pvJson, err := json.Marshal(pv)
			Expect(err).NotTo(HaveOccurred())
			size, success := pv.Spec.Capacity.Storage().AsInt64()
			for _, backup := range []*mantlev1.MantleBackup{backupSuccess, backupFail} {
				backup.Status.PVCManifest = string(pvcJson)
				backup.Status.PVManifest = string(pvJson)
				Expect(success).To(BeTrue())
				backup.Status.SnapSize = &size
			}
		})

		It("generates correct names", func(ctx SpecContext) {
			for _, backup := range []*mantlev1.MantleBackup{backupSuccess, backupFail} {
				Expect(MakeVerifyImageName(backup)).To(Equal(mantleVerifyImagePrefix + string(backup.GetUID())))
				Expect(MakeVerifyJobName(backup)).To(Equal(MantleVerifyJobPrefix + string(backup.GetUID())))
				Expect(MakeVerifyPVName(backup)).To(Equal(mantleVerifyPVPrefix + string(backup.GetUID())))
				Expect(MakeVerifyPVCName(backup)).To(Equal(mantleVerifyPVCPrefix + string(backup.GetUID())))
			}
		})

		It("should create PV, PVC, and Job by the first verify process", func(ctx SpecContext) {
			_, err := reconciler.verify(ctx, backupSuccess).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			// check resources created by verify method
			checkPV(ctx, backupSuccess, pv)
			checkPVC(ctx, backupSuccess, pvc)
			job := checkJobSpec(ctx, backupSuccess)
			// Job should not be completed yet
			Expect(job.Status.Conditions).To(BeEmpty())
			// `verified` field in status should not be set yet
			Expect(getVerifyCondition(ctx, backupSuccess)).To(BeNil())
		})

		It("should mark verified when Job completes successfully", func(ctx SpecContext) {
			// Update the Job to Completed
			var currentJob batchv1.Job
			err := k8sClient.Get(ctx, types.NamespacedName{
				Name:      MakeVerifyJobName(backupSuccess),
				Namespace: podNamespace,
			}, &currentJob)
			Expect(err).NotTo(HaveOccurred())

			updatedJob := currentJob.DeepCopy()
			// To avoid validation error
			updatedJob.Status.StartTime = new(metav1.NewTime(time.Now()))
			updatedJob.Status.CompletionTime = new(metav1.NewTime(time.Now()))
			if updatedJob.Status.Conditions == nil {
				updatedJob.Status.Conditions = []batchv1.JobCondition{}
			}
			updatedJob.Status.Conditions = append(updatedJob.Status.Conditions,
				batchv1.JobCondition{ // To avoid validation error
					Type:               batchv1.JobSuccessCriteriaMet,
					Status:             corev1.ConditionTrue,
					Message:            "dummy",
					Reason:             "dummy",
					LastTransitionTime: metav1.NewTime(time.Now()),
				},
				batchv1.JobCondition{ // The important one
					Type:               batchv1.JobComplete,
					Status:             corev1.ConditionTrue,
					Message:            "dummy",
					Reason:             "dummy",
					LastTransitionTime: metav1.NewTime(time.Now()),
				})
			err = k8sClient.Status().Patch(ctx, updatedJob, client.MergeFrom(&currentJob))
			Expect(err).NotTo(HaveOccurred())

			_, err = reconciler.verify(ctx, backupSuccess).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			checkPV(ctx, backupSuccess, pv)
			checkPVC(ctx, backupSuccess, pvc)
			checkJobSpec(ctx, backupSuccess)
			// `verified` field in status should be True
			condStatus := getVerifyCondition(ctx, backupSuccess)
			Expect(condStatus).NotTo(BeNil())
			Expect(*condStatus).To(Equal(metav1.ConditionTrue))
		})

		It("should mark not verified when Job fails", func(ctx SpecContext) {
			_, err := reconciler.verify(ctx, backupFail).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			// Update the Job to Failed
			var currentJob batchv1.Job
			err = k8sClient.Get(ctx, types.NamespacedName{
				Name:      MakeVerifyJobName(backupFail),
				Namespace: podNamespace,
			}, &currentJob)
			Expect(err).NotTo(HaveOccurred())

			updatedJob := currentJob.DeepCopy()
			// To avoid validation error
			updatedJob.Status.StartTime = new(metav1.NewTime(time.Now()))
			if updatedJob.Status.Conditions == nil {
				updatedJob.Status.Conditions = []batchv1.JobCondition{}
			}
			updatedJob.Status.Conditions = append(updatedJob.Status.Conditions,
				batchv1.JobCondition{ // To avoid validation error
					Type:               batchv1.JobFailureTarget,
					Status:             corev1.ConditionTrue,
					Message:            "dummy",
					Reason:             "dummy",
					LastTransitionTime: metav1.NewTime(time.Now()),
				},
				batchv1.JobCondition{ // The important one
					Type:               batchv1.JobFailed,
					Status:             corev1.ConditionTrue,
					Message:            "dummy",
					Reason:             "dummy",
					LastTransitionTime: metav1.NewTime(time.Now()),
				})
			err = k8sClient.Status().Patch(ctx, updatedJob, client.MergeFrom(&currentJob))
			Expect(err).NotTo(HaveOccurred())

			_, err = reconciler.verify(ctx, backupFail).ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())
			checkPV(ctx, backupFail, pv)
			checkPVC(ctx, backupFail, pvc)
			checkJobSpec(ctx, backupFail)
			// `verified` field in status should be False
			condStatus := getVerifyCondition(ctx, backupFail)
			Expect(condStatus).NotTo(BeNil())
			Expect(*condStatus).To(Equal(metav1.ConditionFalse))
		})

		It("should set the specified labels to the Pod of the verify Job", func(ctx SpecContext) {
			reconciler.jobPodLabels = map[string]string{testJobPodLabelKey: testJobPodLabelValue}
			DeferCleanup(func() { reconciler.jobPodLabels = nil })

			jobName := util.GetUniqueName("verify-job-")
			_, err := reconciler.createOrUpdateVerifyJob(ctx, jobName, "dummy-pvc").ToCtrlResult()
			Expect(err).NotTo(HaveOccurred())

			var job batchv1.Job
			err = k8sClient.Get(ctx, types.NamespacedName{Name: jobName, Namespace: podNamespace}, &job)
			Expect(err).NotTo(HaveOccurred())
			Expect(job.Spec.Template.Labels).To(HaveKeyWithValue(testJobPodLabelKey, testJobPodLabelValue))
		})

		It("quit", func(ctx SpecContext) {
			mgrUtil.Stop()
		})
	})
})
