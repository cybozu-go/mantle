package controller

import (
	"context"
	"encoding/json"
	"net"

	mantlev1 "github.com/cybozu-go/mantle/api/v1"
	"github.com/cybozu-go/mantle/internal/ceph"
	"github.com/cybozu-go/mantle/internal/controller/domain"
	"github.com/cybozu-go/mantle/internal/testutil"
	"github.com/cybozu-go/mantle/pkg/controller/proto"
	"github.com/cybozu-go/mantle/test/util"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
)

const (
	replicationTestEndpoint = "localhost:50051"
)

type replicationUnitTest struct {
	mgrUtil testutil.ManagerUtil
	server  *grpc.Server
	conn    *grpc.ClientConn
	client  proto.MantleServiceClient
	ns      string
}

var _ = Describe("Replication unit tests", func() {
	var test replicationUnitTest

	BeforeEach(func(ctx SpecContext) {
		By("prepares Replication server", func() {
			test.mgrUtil = testutil.NewManagerUtil(context.Background(), cfg, scheme.Scheme)
			test.ns = resMgr.CreateNamespace()

			test.server = grpc.NewServer()
			proto.RegisterMantleServiceServer(test.server, NewSecondaryServer(k8sClient, resMgr.ClusterID))
			l, err := net.Listen("tcp", replicationTestEndpoint)
			Expect(err).NotTo(HaveOccurred())

			go func() {
				err := test.server.Serve(l)
				Expect(err).NotTo(HaveOccurred())
			}()

			test.mgrUtil.Start()
		})

		By("creates gRPC client", func() {
			var err error
			test.conn, err = grpc.NewClient(
				replicationTestEndpoint,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
			Expect(err).NotTo(HaveOccurred())

			test.client = proto.NewMantleServiceClient(test.conn)
		})
	})

	AfterEach(func(ctx SpecContext) {
		By("closes gRPC client", func() {
			err := test.conn.Close()
			Expect(err).NotTo(HaveOccurred())
		})

		By("stops server", func() {
			test.server.GracefulStop()

			test.mgrUtil.Stop()
		})
	})

	Context("CreateUpdatePVC", test.testCreateUpdatePVC)
	Context("CreateMantleBackup", test.testCreateMantleBackup)
})

func (test *replicationUnitTest) newRequestPVC() *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      util.GetUniqueName("test-pvc-"),
			Namespace: test.ns,
			Annotations: map[string]string{
				domain.AnnotRemoteUID: util.GetUniqueName("test-remote-uid-"),
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
			StorageClassName: new(resMgr.StorageClassName),
		},
	}
}

func (test *replicationUnitTest) testCreateUpdatePVC() {
	// CSATEST-1492
	It("calls CreateOrUpdatePVC twice with the different PVC sizes and should not update the PVC size", func() {
		ctx := context.Background()

		srcPVC := test.newRequestPVC()
		srcPVC.Annotations["dummy"] = "test-1"

		By("creating a PVC")
		pvcRaw, err := json.Marshal(srcPVC)
		Expect(err).NotTo(HaveOccurred())
		res, err := test.client.CreateOrUpdatePVC(ctx, &proto.CreateOrUpdatePVCRequest{
			Pvc: pvcRaw,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).NotTo(BeNil())
		uid := res.GetUid()

		By("updating the PVC with the different storage size")
		// this annotation is to verify that fields besides PVC size are updated
		srcPVC.Annotations["dummy"] = "test-2"
		srcPVC.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("2Gi")
		pvcRaw, err = json.Marshal(srcPVC)
		Expect(err).NotTo(HaveOccurred())
		res, err = test.client.CreateOrUpdatePVC(ctx, &proto.CreateOrUpdatePVCRequest{
			Pvc: pvcRaw,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).NotTo(BeNil())

		Expect(res.GetUid()).To(Equal(uid))

		By("getting PVC")
		pvc := &corev1.PersistentVolumeClaim{}
		err = k8sClient.Get(ctx, types.NamespacedName{
			Namespace: srcPVC.Namespace,
			Name:      srcPVC.Name,
		}, pvc)
		Expect(err).NotTo(HaveOccurred())

		Expect(pvc.Annotations["dummy"]).To(Equal("test-2"))
		// the storage size should not be updated
		Expect(pvc.Spec.Resources.Requests.Storage().String()).To(Equal("1Gi"))
	})

	DescribeTable("should reject an invalid request",
		func(ctx SpecContext, mutate func(*corev1.PersistentVolumeClaim)) {
			pvc := test.newRequestPVC()
			mutate(pvc)

			pvcRaw, err := json.Marshal(pvc)
			Expect(err).NotTo(HaveOccurred())
			_, err = test.client.CreateOrUpdatePVC(ctx, &proto.CreateOrUpdatePVCRequest{Pvc: pvcRaw})
			Expect(err).To(HaveOccurred())
		},
		Entry("when the remote-uid annotation is missing", func(pvc *corev1.PersistentVolumeClaim) {
			delete(pvc.Annotations, domain.AnnotRemoteUID)
		}),
		Entry("when the cluster-id derived from the StorageClass is not set", func(pvc *corev1.PersistentVolumeClaim) {
			pvc.Spec.StorageClassName = nil
		}),
		Entry("when the cluster-id(StorageClass) is different from the managed one", func(pvc *corev1.PersistentVolumeClaim) {
			pvc.Spec.StorageClassName = new(resMgr.StorageClassNameAnother)
		}),
	)

	It("should reject a different remote-uid annotation until the existing one is rewritten to it", func(ctx SpecContext) {
		pvc := test.newRequestPVC()
		pvcRaw, err := json.Marshal(pvc)
		Expect(err).NotTo(HaveOccurred())
		_, err = test.client.CreateOrUpdatePVC(ctx, &proto.CreateOrUpdatePVCRequest{Pvc: pvcRaw})
		Expect(err).NotTo(HaveOccurred())

		// Update the same PVC with a different remote-uid.
		pvc.Annotations[domain.AnnotRemoteUID] = util.GetUniqueName("test-different-uid-")
		pvcRaw, err = json.Marshal(pvc)
		Expect(err).NotTo(HaveOccurred())
		_, err = test.client.CreateOrUpdatePVC(ctx, &proto.CreateOrUpdatePVCRequest{Pvc: pvcRaw})
		Expect(err).To(HaveOccurred())

		// Rewrite the existing remote-uid, and send the same request again.
		var existing corev1.PersistentVolumeClaim
		err = k8sClient.Get(ctx, types.NamespacedName{Namespace: pvc.Namespace, Name: pvc.Name}, &existing)
		Expect(err).NotTo(HaveOccurred())
		existing.Annotations[domain.AnnotRemoteUID] = pvc.Annotations[domain.AnnotRemoteUID]
		err = k8sClient.Update(ctx, &existing)
		Expect(err).NotTo(HaveOccurred())
		_, err = test.client.CreateOrUpdatePVC(ctx, &proto.CreateOrUpdatePVCRequest{Pvc: pvcRaw})
		Expect(err).NotTo(HaveOccurred())
	})
}

func (test *replicationUnitTest) newMantleBackup() *mantlev1.MantleBackup {
	GinkgoHelper()
	snapshot := ceph.RBDSnapshot{}
	err := json.Unmarshal(
		[]byte(`{"id":3,"name":"snap1","size":524288000,"protected":"false","timestamp":"Fri May  9 07:58:12 2025"}`),
		&snapshot,
	)
	Expect(err).NotTo(HaveOccurred())

	return &mantlev1.MantleBackup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      util.GetUniqueName("test-mb-"),
			Namespace: test.ns,
			Labels: map[string]string{
				domain.LabelClusterID:         resMgr.ClusterID,
				labelRemoteBackupTargetPVCUID: util.GetUniqueName("test-remote-pvc-uid-"),
				labelLocalBackupTargetPVCUID:  util.GetUniqueName("test-local-pvc-uid-"),
			},
			Annotations: map[string]string{
				domain.AnnotRemoteUID: util.GetUniqueName("test-remote-uid-"),
			},
		},
		Spec: mantlev1.MantleBackupSpec{
			PVC:                 util.GetUniqueName("test-pvc-"),
			Expire:              "1d",
			TransferCompression: transferCompressionZstd,
		},
		Status: mantlev1.MantleBackupStatus{
			CreatedAt:        metav1.Time(snapshot.Timestamp),
			SnapSize:         new(snapshot.Size),
			TransferPartSize: new(resource.MustParse("1Gi")),
		},
	}
}

func (test *replicationUnitTest) expectPersistedMantleBackup(ctx SpecContext, expected *mantlev1.MantleBackup) {
	GinkgoHelper()

	actual := &mantlev1.MantleBackup{}
	err := k8sClient.Get(ctx, types.NamespacedName{
		Namespace: expected.Namespace,
		Name:      expected.Name,
	}, actual)
	Expect(err).NotTo(HaveOccurred())

	Expect(actual.Labels).To(Equal(expected.Labels))
	Expect(actual.Annotations).To(Equal(expected.Annotations))
	Expect(actual.Spec.PVC).To(Equal(expected.Spec.PVC))
	Expect(actual.Spec.Expire).To(Equal(expected.Spec.Expire))
	Expect(actual.Status.CreatedAt.Equal(&expected.Status.CreatedAt)).To(BeTrue())
	Expect(actual.Status.SnapSize).To(Equal(expected.Status.SnapSize))
	Expect(actual.Status.TransferPartSize).To(Equal(expected.Status.TransferPartSize))
	Expect(actual.Spec.TransferCompression).To(Equal(expected.Spec.TransferCompression))
}

func (test *replicationUnitTest) testCreateMantleBackup() {
	It("should create MantleBackup with statuses", func(ctx SpecContext) {
		// Arrange
		mb := test.newMantleBackup()
		mbJson, err := json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		// Act
		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		// Assert
		test.expectPersistedMantleBackup(ctx, mb)
	})

	It("should be idempotent", func(ctx SpecContext) {
		// Arrange
		mb := test.newMantleBackup()
		mbJson, err := json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		// Act
		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		// Assert
		test.expectPersistedMantleBackup(ctx, mb)
	})

	It("should not update MantleBackup if it already exists", func(ctx SpecContext) {
		// Arrange
		mb := test.newMantleBackup()
		mbJson, err := json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		// Modify the MantleBackup object
		origMB := mb.DeepCopy()
		mb.Status.TransferPartSize = new(resource.MustParse("2Gi"))
		Expect(mb.Status.TransferPartSize).NotTo(Equal(origMB.Status.TransferPartSize))
		mbJson, err = json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		// Act
		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		// Assert
		test.expectPersistedMantleBackup(ctx, origMB)
	})

	It("updates the secondary's priority label if it is added on the primary after the MantleBackup already exists", func(ctx SpecContext) {
		// Arrange
		mb := test.newMantleBackup()

		// This MantleBackup is never deleted, so it persists after this test case
		// finishes and remains visible to every other test case sharing this envtest
		// cluster. Mark it as synced so no other test case mistakes it for an unsynced
		// high priority backup it must wait for.
		meta.SetStatusCondition(&mb.Status.Conditions, metav1.Condition{
			Type:   mantlev1.BackupConditionSyncedToRemote,
			Status: metav1.ConditionTrue,
			Reason: mantlev1.ConditionReasonSyncedToRemoteNoProblem,
		})
		mbJson, err := json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		mb.Labels[LabelBackupPriority] = labelBackupPriorityHigh
		mbJson, err = json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		// Act
		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		// Assert
		test.expectPersistedMantleBackup(ctx, mb)
	})

	It("removes the secondary's priority label if it is removed on the primary after the MantleBackup already exists", func(ctx SpecContext) {
		// Arrange
		mb := test.newMantleBackup()
		mb.Labels[LabelBackupPriority] = labelBackupPriorityHigh

		// This MantleBackup is never deleted, so it persists after this test case
		// finishes and remains visible to every other test case sharing this envtest
		// cluster. Mark it as synced so no other test case mistakes it for an unsynced
		// high priority backup it must wait for.
		meta.SetStatusCondition(&mb.Status.Conditions, metav1.Condition{
			Type:   mantlev1.BackupConditionSyncedToRemote,
			Status: metav1.ConditionTrue,
			Reason: mantlev1.ConditionReasonSyncedToRemoteNoProblem,
		})
		mbJson, err := json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		delete(mb.Labels, LabelBackupPriority)
		mbJson, err = json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		// Act
		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		// Assert
		test.expectPersistedMantleBackup(ctx, mb)
	})

	It("should set status if MantleBackup already exists without status", func(ctx SpecContext) {
		// Arrange
		mb := test.newMantleBackup()
		mb2 := mb.DeepCopy()
		mb2.Status = mantlev1.MantleBackupStatus{} // Clear status
		err := k8sClient.Create(ctx, mb2)
		Expect(err).NotTo(HaveOccurred())

		mbJson, err := json.Marshal(mb)
		Expect(err).NotTo(HaveOccurred())

		// Act
		_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
			MantleBackup: mbJson,
		})
		Expect(err).NotTo(HaveOccurred())

		// Assert
		test.expectPersistedMantleBackup(ctx, mb)
	})

	// Each Entry mutates a valid MantleBackup so that it is malformed, then expects
	// the create request to be rejected.
	DescribeTable("rejects a malformed MantleBackup",
		func(ctx SpecContext, mutate func(*mantlev1.MantleBackup)) {
			mb := test.newMantleBackup()
			mutate(mb)

			mbJson, err := json.Marshal(mb)
			Expect(err).NotTo(HaveOccurred())

			_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
				MantleBackup: mbJson,
			})
			Expect(err).To(HaveOccurred())
		},
		Entry("without the cluster ID label",
			func(mb *mantlev1.MantleBackup) { delete(mb.Labels, domain.LabelClusterID) }),
		Entry("with a different cluster ID label",
			func(mb *mantlev1.MantleBackup) {
				mb.Labels[domain.LabelClusterID] = util.GetUniqueName("test-different-cluster-id-")
			}),
		Entry("without the remote PVC UID label",
			func(mb *mantlev1.MantleBackup) { delete(mb.Labels, labelRemoteBackupTargetPVCUID) }),
		Entry("without the local PVC UID label",
			func(mb *mantlev1.MantleBackup) { delete(mb.Labels, labelLocalBackupTargetPVCUID) }),
		Entry("without any labels (empty map)",
			func(mb *mantlev1.MantleBackup) { mb.Labels = map[string]string{} }),
		Entry("without any labels (nil map)",
			func(mb *mantlev1.MantleBackup) { mb.Labels = nil }),
		Entry("without any annotations (empty map)",
			func(mb *mantlev1.MantleBackup) { mb.Annotations = map[string]string{} }),
		Entry("without any annotations (nil map)",
			func(mb *mantlev1.MantleBackup) { mb.Annotations = nil }),
		Entry("without the remote UID annotation",
			func(mb *mantlev1.MantleBackup) {
				// Keep the annotations map non-nil (a nil map would be rejected by the
				// nil check instead of the dedicated annotation check) by replacing it
				// with one that lacks domain.AnnotRemoteUID.
				mb.Annotations = map[string]string{"mantle.cybozu.io/dummy": "x"}
			}),
	)

	// Each Entry first creates a valid MantleBackup, then mutates it so that it
	// conflicts with the persisted one, and expects the second create to be rejected.
	DescribeTable("rejects a MantleBackup conflicting with the existing one",
		func(ctx SpecContext, mutate func(*mantlev1.MantleBackup)) {
			mb := test.newMantleBackup()
			mbJson, err := json.Marshal(mb)
			Expect(err).NotTo(HaveOccurred())
			_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
				MantleBackup: mbJson,
			})
			Expect(err).NotTo(HaveOccurred())

			mutate(mb)

			mbJson, err = json.Marshal(mb)
			Expect(err).NotTo(HaveOccurred())
			_, err = test.client.CreateMantleBackup(ctx, &proto.CreateMantleBackupRequest{
				MantleBackup: mbJson,
			})
			Expect(err).To(HaveOccurred())
		},
		Entry("with a different local PVC UID label",
			func(mb *mantlev1.MantleBackup) {
				mb.Labels[labelLocalBackupTargetPVCUID] = util.GetUniqueName("test-different-uid-")
			}),
		Entry("with a different remote UID annotation",
			func(mb *mantlev1.MantleBackup) {
				mb.Annotations[domain.AnnotRemoteUID] = util.GetUniqueName("test-different-uid-")
			}),
	)
}
