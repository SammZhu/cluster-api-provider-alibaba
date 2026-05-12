package controller

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util"
	"sigs.k8s.io/cluster-api/util/annotations"
	"sigs.k8s.io/cluster-api/util/conditions"
	"sigs.k8s.io/cluster-api/util/patch"
	"sigs.k8s.io/cluster-api/util/predicates"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	infrav1 "github.com/openshift/cluster-api-provider-alibaba/api/v1beta1"
	alibabaClient "github.com/openshift/cluster-api-provider-alibaba/pkg/client"
)

// AlibabaCloudMachineReconciler reconciles an AlibabaCloudMachine object.
type AlibabaCloudMachineReconciler struct {
	client.Client
	Scheme                    *runtime.Scheme
	Log                       logr.Logger
	AlibabaCloudClientBuilder alibabaClient.ClientBuilderFunc
}

// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=alibabacloudmachines,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=alibabacloudmachines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=alibabacloudmachines/finalizers,verbs=update
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines;machines/status,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch

// SetupWithManager sets up the controller with the Manager.
func (r *AlibabaCloudMachineReconciler) SetupWithManager(ctx context.Context, mgr ctrl.Manager, options controller.Options) error {
	log := ctrl.LoggerFrom(ctx)
	return ctrl.NewControllerManagedBy(mgr).
		For(&infrav1.AlibabaCloudMachine{}).
		WithOptions(options).
		WithEventFilter(predicates.ResourceNotPaused(mgr.GetScheme(), log)).
		Complete(r)
}

// Reconcile handles AlibabaCloudMachine reconciliation.
func (r *AlibabaCloudMachineReconciler) Reconcile(ctx context.Context, req ctrl.Request) (_ ctrl.Result, reterr error) {
	log := ctrl.LoggerFrom(ctx)

	alibabaCloudMachine := &infrav1.AlibabaCloudMachine{}
	if err := r.Get(ctx, req.NamespacedName, alibabaCloudMachine); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	machine, err := util.GetOwnerMachine(ctx, r.Client, alibabaCloudMachine.ObjectMeta)
	if err != nil {
		return ctrl.Result{}, err
	}
	if machine == nil {
		log.Info("Machine Controller has not yet set OwnerRef")
		return ctrl.Result{}, nil
	}

	cluster, err := util.GetClusterFromMetadata(ctx, r.Client, machine.ObjectMeta)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("AlibabaCloudMachine owner Machine is missing cluster label or cluster does not exist: %w", err)
	}
	if cluster == nil {
		log.Info("Cluster not found, skipping")
		return ctrl.Result{}, nil
	}

	if annotations.IsPaused(cluster, alibabaCloudMachine) {
		log.Info("AlibabaCloudMachine or linked Cluster is marked as paused, skipping reconciliation")
		return ctrl.Result{}, nil
	}

	alibabaCluster := &infrav1.AlibabaCloudCluster{}
	infraRef := client.ObjectKey{
		Namespace: alibabaCloudMachine.Namespace,
		Name:      cluster.Spec.InfrastructureRef.Name,
	}
	if err := r.Get(ctx, infraRef, alibabaCluster); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to get AlibabaCloudCluster: %w", err)
	}

	patchHelper, err := patch.NewHelper(alibabaCloudMachine, r.Client)
	if err != nil {
		return ctrl.Result{}, err
	}
	defer func() {
		if err := patchHelper.Patch(ctx, alibabaCloudMachine,
			patch.WithOwnedConditions{Conditions: []string{clusterv1.ReadyCondition}},
		); err != nil && reterr == nil {
			reterr = err
		}
	}()

	if !alibabaCloudMachine.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, alibabaCloudMachine)
	}

	return r.reconcileNormal(ctx, machine, alibabaCluster, alibabaCloudMachine)
}

func (r *AlibabaCloudMachineReconciler) reconcileNormal(
	ctx context.Context,
	machine *clusterv1.Machine,
	alibabaCluster *infrav1.AlibabaCloudCluster,
	alibabaCloudMachine *infrav1.AlibabaCloudMachine,
) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)

	controllerutil.AddFinalizer(alibabaCloudMachine, infrav1.MachineFinalizer)

	if !alibabaCluster.Status.Ready {
		log.Info("AlibabaCloudCluster is not ready yet, requeueing")
		conditions.Set(alibabaCloudMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  "ClusterInfrastructureNotReady",
			Message: "cluster infrastructure not ready",
		})
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}

	region := alibabaCloudMachine.Spec.RegionID
	if region == "" {
		region = alibabaCluster.Spec.Region
	}

	alibabaSDKClient, err := r.AlibabaCloudClientBuilder(r.Client, region)
	if err != nil {
		conditions.Set(alibabaCloudMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  "AlibabaClientError",
			Message: err.Error(),
		})
		return ctrl.Result{}, fmt.Errorf("failed to create Alibaba Cloud client: %w", err)
	}

	instance, err := r.findOrCreateInstance(ctx, alibabaSDKClient, machine, alibabaCluster, alibabaCloudMachine)
	if err != nil {
		conditions.Set(alibabaCloudMachine, metav1.Condition{
			Type:    clusterv1.ReadyCondition,
			Status:  metav1.ConditionFalse,
			Reason:  "InstanceReconcileError",
			Message: err.Error(),
		})
		return ctrl.Result{}, err
	}
	if instance == nil {
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}

	conditions.Set(alibabaCloudMachine, metav1.Condition{
		Type:   clusterv1.ReadyCondition,
		Status: metav1.ConditionTrue,
		Reason: "AlibabaCloudMachineReady",
	})
	alibabaCloudMachine.Status.Ready = true
	log.Info("AlibabaCloudMachine reconciled successfully", "instanceID", alibabaCloudMachine.Status.InstanceID)
	return ctrl.Result{}, nil
}

func (r *AlibabaCloudMachineReconciler) reconcileDelete(ctx context.Context, alibabaCloudMachine *infrav1.AlibabaCloudMachine) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	log.Info("Reconciling AlibabaCloudMachine delete")

	if alibabaCloudMachine.Status.InstanceID != nil {
		if err := r.deleteInstance(ctx, alibabaCloudMachine); err != nil {
			return ctrl.Result{}, err
		}
	}

	controllerutil.RemoveFinalizer(alibabaCloudMachine, infrav1.MachineFinalizer)
	return ctrl.Result{}, nil
}

// findOrCreateInstance looks up an existing ECS instance by ProviderID or creates a new one.
// Returns nil if the instance is not yet Running (caller should requeue).
func (r *AlibabaCloudMachineReconciler) findOrCreateInstance(
	ctx context.Context,
	alibabaSDKClient alibabaClient.Client,
	machine *clusterv1.Machine,
	alibabaCluster *infrav1.AlibabaCloudCluster,
	alibabaCloudMachine *infrav1.AlibabaCloudMachine,
) (*instanceInfo, error) {
	log := ctrl.LoggerFrom(ctx)

	if alibabaCloudMachine.Status.InstanceID != nil {
		info, err := r.describeInstance(ctx, alibabaSDKClient, *alibabaCloudMachine.Status.InstanceID)
		if err != nil {
			return nil, err
		}
		if info != nil {
			return r.syncInstanceStatus(alibabaCloudMachine, info), nil
		}
	}

	log.Info("Creating ECS instance", "machine", machine.Name)
	info, err := r.createInstance(ctx, alibabaSDKClient, machine, alibabaCluster, alibabaCloudMachine)
	if err != nil {
		return nil, err
	}
	return info, nil
}

// instanceInfo holds normalised data about an ECS instance.
type instanceInfo struct {
	InstanceID string
	State      infrav1.InstanceState
	PrivateIP  string
	PublicIP   string
}

func (r *AlibabaCloudMachineReconciler) describeInstance(ctx context.Context, c alibabaClient.Client, instanceID string) (*instanceInfo, error) {
	resp, err := c.DescribeInstanceByID(instanceID)
	if err != nil {
		return nil, fmt.Errorf("failed to describe instance %s: %w", instanceID, err)
	}
	if resp == nil {
		return nil, nil
	}
	return &instanceInfo{
		InstanceID: resp.InstanceID,
		State:      infrav1.InstanceState(resp.Status),
		PrivateIP:  firstIP(resp.InnerIpAddress.IpAddress),
		PublicIP:   firstIP(resp.PublicIpAddress.IpAddress),
	}, nil
}

func (r *AlibabaCloudMachineReconciler) createInstance(
	ctx context.Context,
	c alibabaClient.Client,
	machine *clusterv1.Machine,
	alibabaCluster *infrav1.AlibabaCloudCluster,
	alibabaCloudMachine *infrav1.AlibabaCloudMachine,
) (*instanceInfo, error) {
	userData, err := r.getUserData(ctx, alibabaCloudMachine)
	if err != nil {
		return nil, err
	}

	diskCategory := "cloud_efficiency"
	diskSize := 40
	if alibabaCloudMachine.Spec.SystemDisk != nil {
		diskCategory = alibabaCloudMachine.Spec.SystemDisk.Category
		diskSize = alibabaCloudMachine.Spec.SystemDisk.Size
	}

	resp, err := c.CreateECSInstance(alibabaClient.CreateInstanceParams{
		RegionID:           alibabaCloudMachine.Spec.RegionID,
		ZoneID:             alibabaCloudMachine.Spec.ZoneID,
		InstanceType:       alibabaCloudMachine.Spec.InstanceType,
		ImageID:            alibabaCloudMachine.Spec.ImageID,
		SecurityGroupIDs:   alibabaCloudMachine.Spec.SecurityGroupIDs,
		VSwitchID:          alibabaCloudMachine.Spec.VSwitchID,
		SystemDiskCategory: diskCategory,
		SystemDiskSize:     diskSize,
		RAMRoleName:        alibabaCloudMachine.Spec.RAMRoleName,
		UserData:           userData,
		Tags:               toSDKTags(alibabaCloudMachine.Spec.Tags, machine.Name, alibabaCluster.Name),
		ResourceGroupID:    alibabaCluster.Spec.ResourceGroupID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create ECS instance: %w", err)
	}

	instanceID := resp.InstanceID
	providerID := fmt.Sprintf("alibabacloud:///%s/%s", alibabaCloudMachine.Spec.RegionID, instanceID)
	alibabaCloudMachine.Spec.ProviderID = &providerID
	alibabaCloudMachine.Status.InstanceID = &instanceID
	alibabaCloudMachine.Status.InstanceState = &infrav1.InstanceStatePending

	return &instanceInfo{InstanceID: instanceID, State: infrav1.InstanceStatePending}, nil
}

func (r *AlibabaCloudMachineReconciler) deleteInstance(ctx context.Context, alibabaCloudMachine *infrav1.AlibabaCloudMachine) error {
	ctrl.LoggerFrom(ctx).Info("Instance deletion not yet fully implemented", "instanceID", *alibabaCloudMachine.Status.InstanceID)
	return nil
}

func (r *AlibabaCloudMachineReconciler) syncInstanceStatus(m *infrav1.AlibabaCloudMachine, info *instanceInfo) *instanceInfo {
	m.Status.InstanceID = &info.InstanceID
	m.Status.InstanceState = &info.State
	addrs := []clusterv1.MachineAddress{}
	if info.PrivateIP != "" {
		addrs = append(addrs, clusterv1.MachineAddress{
			Type:    clusterv1.MachineInternalIP,
			Address: info.PrivateIP,
		})
	}
	if info.PublicIP != "" {
		addrs = append(addrs, clusterv1.MachineAddress{
			Type:    clusterv1.MachineExternalIP,
			Address: info.PublicIP,
		})
	}
	m.Status.Addresses = addrs
	return info
}

func (r *AlibabaCloudMachineReconciler) getUserData(ctx context.Context, m *infrav1.AlibabaCloudMachine) (string, error) {
	if m.Spec.UserDataSecret == nil {
		return "", nil
	}
	// TODO: read secret from Kubernetes API and return base64-decoded userData
	return "", nil
}

func firstIP(ips []string) string {
	if len(ips) > 0 {
		return ips[0]
	}
	return ""
}

func toSDKTags(tags []infrav1.Tag, machineName, clusterName string) []alibabaClient.Tag {
	result := []alibabaClient.Tag{
		{Key: "kubernetes.io/cluster/" + clusterName, Value: "owned"},
		{Key: "k8s.io/cluster-api-machine", Value: machineName},
	}
	for _, t := range tags {
		result = append(result, alibabaClient.Tag{Key: t.Key, Value: t.Value})
	}
	return result
}
