/*
Copyright 2019 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package gridscale

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/gridscale/gsclient-go/v3"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

var (
	// ErrNodePoolNotExist is return if no node pool exists for a given cluster ID
	ErrNodePoolNotExist = errors.New("node pool does not exist")
)

// Interface guard
var _ cloudprovider.NodeGroup = (*NodeGroup)(nil)

// NodeGroup implements cloudprovider.NodeGroup interface. NodeGroup contains
// configuration info and functions to control a set of nodes that have the
// same capacity and set of labels.
type NodeGroup struct {
	id          string
	name        string
	clusterUUID string
	client      nodeGroupClient
	nodeCount   int
	minSize     int
	maxSize     int
}

// MaxSize returns maximum size of the node group.
func (n *NodeGroup) MaxSize(context.Context) int {
	return n.maxSize
}

// MinSize returns minimum size of the node group.
func (n *NodeGroup) MinSize(context.Context) int {
	return n.minSize
}

// TargetSize returns the current target size of the node group. It is possible
// that the number of nodes in Kubernetes is different at the moment but should
// be equal to Size() once everything stabilizes (new nodes finish startup and
// registration or removed nodes are deleted completely). Implementation
// required.
func (n *NodeGroup) TargetSize(context.Context) (int, error) {
	return n.nodeCount, nil
}

// IncreaseSize increases the size of the node group. To delete a node you need
// to explicitly name it and use DeleteNode. This function should wait until
// node group size is updated. Implementation required.
func (n *NodeGroup) IncreaseSize(ctx context.Context, delta int) error {
	if delta <= 0 {
		return fmt.Errorf("delta must be positive, have: %d", delta)
	}

	targetSize := n.nodeCount + delta

	if targetSize > n.MaxSize(ctx) {
		return fmt.Errorf("size increase is too large. current: %d desired: %d max: %d",
			n.nodeCount, targetSize, n.MaxSize(ctx))
	}

	k8sCluster, err := n.client.GetPaaSService(ctx, n.clusterUUID)
	if err != nil {
		return err
	}
	paramenters := k8sCluster.Properties.Parameters
	// Update the node count of the node group
	nodePools, ok := paramenters["pools"].([]interface{})
	if !ok {
		return errors.New("'pools' is not found in cluster parameters")
	}
	// find the node pool that we want to update
	for i, pool := range nodePools {
		nodePoolProperties, ok := pool.(map[string]interface{})
		if !ok {
			return errors.New("node pool properties is not a map")
		}
		nodePoolName, ok := nodePoolProperties["name"].(string)
		if !ok {
			return errors.New("'name' is not found in node pool properties")
		}
		if nodePoolName == n.name {
			nodePoolProperties["count"] = targetSize
			nodePools[i] = nodePoolProperties
			break
		}
	}
	paramenters["pools"] = nodePools
	updateRequestBody := gsclient.PaaSServiceUpdateRequest{
		Parameters: paramenters,
	}
	err = n.client.UpdatePaaSService(ctx, n.clusterUUID, updateRequestBody)
	if err != nil {
		return err
	}
	// update internal cache
	n.nodeCount = targetSize
	return nil
}

// AtomicIncreaseSize is not implemented.
func (n *NodeGroup) AtomicIncreaseSize(ctx context.Context, delta int) error {
	return cloudprovider.ErrNotImplemented
}

// DeleteNodes deletes nodes from this node group (and also increasing the size
// of the node group with that). Error is returned either on failure or if the
// given node doesn't belong to this node group. This function should wait
// until node group size is updated. Implementation required.
func (n *NodeGroup) DeleteNodes(ctx context.Context, nodes []*apiv1.Node) error {
	klog.V(4).Infof("Deleting nodes: %v from node group %s", nodes, n.name)

	targetSize := n.nodeCount - len(nodes)
	k8sCluster, err := n.client.GetPaaSService(ctx, n.clusterUUID)
	if err != nil {
		return err
	}
	paramenters := k8sCluster.Properties.Parameters
	// Update the node count of the node group
	nodePools, ok := paramenters["pools"].([]interface{})
	if !ok {
		return errors.New("'pools' is not found in cluster parameters")
	}
	// find the node pool that we want to update
	for i, pool := range nodePools {
		nodePoolProperties, ok := pool.(map[string]interface{})
		if !ok {
			return errors.New("node pool properties is not a map")
		}
		nodePoolName, ok := nodePoolProperties["name"].(string)
		if !ok {
			return errors.New("'name' is not found in node pool properties")
		}
		if nodePoolName == n.name {
			nodePoolProperties["count"] = targetSize
			nodePools[i] = nodePoolProperties
			break
		}
	}
	paramenters["pools"] = nodePools
	updateRequestBody := gsclient.PaaSServiceUpdateRequest{
		Parameters: paramenters,
	}
	err = n.client.UpdatePaaSService(ctx, n.clusterUUID, updateRequestBody)
	if err != nil {
		return err
	}
	// update internal cache
	n.nodeCount = targetSize
	return nil
}

// ForceDeleteNodes deletes nodes from this node group, without checking for
// constraints like minimal size validation etc. Error is returned either on
// failure or if the given node doesn't belong to this node group. This function
// should wait until node group size is updated.
func (n *NodeGroup) ForceDeleteNodes(context.Context, []*apiv1.Node) error {
	return cloudprovider.ErrNotImplemented
}

// DecreaseTargetSize decreases the target size of the node group. This function
// doesn't permit to delete any existing node and can be used only to reduce the
// request for new nodes that have not been yet fulfilled. Delta should be negative.
// It is assumed that cloud provider will not delete the existing nodes when there
// is an option to just decrease the target. Implementation required.
func (n *NodeGroup) DecreaseTargetSize(ctx context.Context, delta int) error {
	if delta >= 0 {
		return fmt.Errorf("delta must be negative, have: %d", delta)
	}

	targetSize := n.nodeCount + delta
	if targetSize < n.MinSize(ctx) {
		return fmt.Errorf("size decrease is too small. current: %d desired: %d min: %d",
			n.nodeCount, targetSize, n.MinSize(ctx))
	}

	k8sCluster, err := n.client.GetPaaSService(ctx, n.clusterUUID)
	if err != nil {
		return err
	}
	paramenters := k8sCluster.Properties.Parameters
	// Update the node count of the node group
	nodePools, ok := paramenters["pools"].([]interface{})
	if !ok {
		return errors.New("'pools' is not found in cluster parameters")
	}
	// find the node pool that we want to update
	for i, pool := range nodePools {
		nodePoolProperties, ok := pool.(map[string]interface{})
		if !ok {
			return errors.New("node pool properties is not a map")
		}
		nodePoolName, ok := nodePoolProperties["name"].(string)
		if !ok {
			return errors.New("'name' is not found in node pool properties")
		}
		if nodePoolName == n.name {
			nodePoolProperties["count"] = targetSize
			nodePools[i] = nodePoolProperties
			break
		}
	}
	paramenters["pools"] = nodePools
	updateRequestBody := gsclient.PaaSServiceUpdateRequest{
		Parameters: paramenters,
	}
	err = n.client.UpdatePaaSService(ctx, n.clusterUUID, updateRequestBody)
	if err != nil {
		return err
	}
	// update internal cache
	n.nodeCount = targetSize
	return nil
}

// Id returns an unique identifier of the node group.
func (n *NodeGroup) Id() string {
	return n.id
}

// Debug returns a string containing all information regarding this node group.
func (n *NodeGroup) Debug(ctx context.Context) string {
	return fmt.Sprintf("cluster ID: %s (min:%d max:%d)", n.Id(), n.MinSize(ctx), n.MaxSize(ctx))
}

// Nodes returns a list of all nodes that belong to this node group.  It is
// required that Instance objects returned by this method have Id field set.
// Other fields are optional.
// TODO: identify which nodes belong to this node group
func (n *NodeGroup) Nodes(ctx context.Context) ([]cloudprovider.Instance, error) {
	//TODO(arslan): after increasing a node pool, the number of nodes is not
	//anymore equal to the cache here. We should return a placeholder node for
	//that. As an example PR check this out:
	//https://github.com/kubernetes/autoscaler/pull/2235

	serverList, err := n.client.GetServerList(ctx)
	if err != nil {
		return nil, err
	}

	var gskNodeList []gsclient.Server
	for _, server := range serverList {
		if n.doesNodeMatch(server) {
			gskNodeList = append(gskNodeList, server)
		}
	}
	nodeList := toInstances(gskNodeList)

	return nodeList, nil
}

func (n *NodeGroup) doesNodeMatch(server gsclient.Server) bool {
	// skip master node
	if strings.Contains(server.Properties.Name, "master") {
		return false
	}

	// write server labels into a map for easier lookup
	labelMap := make(map[string]struct{}, len(server.Properties.Labels))

	containsPoolLabel := false

	for _, label := range server.Properties.Labels {
		labelMap[label] = struct{}{}

		if strings.HasPrefix(label, "#gsk-pool#") {
			containsPoolLabel = true
		}
	}

	// Build expected labels which relate the server to this node group
	expectedClusterLabel := fmt.Sprintf("#gsk#%s", n.clusterUUID)
	expectedPoolLabel := fmt.Sprintf("#gsk-pool#%s", n.name)

	// skip nodes not belonging to this cluster
	if _, found := labelMap[expectedClusterLabel]; !found {
		return false
	}

	// Keep nodes which have the pool label (added in GSK 1.31)
	if _, found := labelMap[expectedPoolLabel]; found {
		return true
	}

	// Here the server is part of this cluster but not of this pool.
	// For backwards compatibility it could be that this cluster does not (yet) have the newly introduced
	// "#gsk-pool#" label. We want to handle that.
	// If the server has ANY pool label, we assume it correctly does not belong to this node group.
	// If the server does not have ANY pool label, it may have not yet been labeled after the upgrade.
	// In the last case, we match based on the server name.
	if !containsPoolLabel {
		// keep nodes whose name indicates they belong to this node group
		return strings.Contains(server.Properties.Name, n.name)
	}

	return false
}

// TemplateNodeInfo returns a framework.NodeInfo structure of an empty
// (as if just started) node. This will be used in scale-up simulations to
// predict what would a new node look like if a node group was expanded. The returned
// NodeInfo is expected to have a fully populated Node object, with all of the labels,
// capacity and allocatable information as well as all pods that are started on
// the node by default, using manifest (most likely only kube-proxy). Implementation optional.
func (n *NodeGroup) TemplateNodeInfo(context.Context) (*framework.NodeInfo, error) {
	return nil, cloudprovider.ErrNotImplemented
}

// Exist checks if the node group really exists on the cloud provider side.
// Allows to tell the theoretical node group from the real one. Implementation
// required.
func (n *NodeGroup) Exist(context.Context) bool {
	return true
}

// Create creates the node group on the cloud provider side. Implementation
// optional.
func (n *NodeGroup) Create(context.Context) (cloudprovider.NodeGroup, error) {
	return nil, cloudprovider.ErrNotImplemented
}

// Delete deletes the node group on the cloud provider side.  This will be
// executed only for autoprovisioned node groups, once their size drops to 0.
// Implementation optional.
func (n *NodeGroup) Delete(context.Context) error {
	return cloudprovider.ErrNotImplemented
}

// Autoprovisioned returns true if the node group is autoprovisioned. An
// autoprovisioned group was created by CA and can be deleted when scaled to 0.
func (n *NodeGroup) Autoprovisioned(context.Context) bool {
	return false
}

// GetOptions returns NodeGroupAutoscalingOptions that should be used for this particular
// NodeGroup. Returning a nil will result in using default options.
func (n *NodeGroup) GetOptions(ctx context.Context, defaults config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error) {
	return nil, cloudprovider.ErrNotImplemented
}

// toInstances converts a slice of gsclient.Server to
// cloudprovider.Instance
func toInstances(nodes []gsclient.Server) []cloudprovider.Instance {
	instances := make([]cloudprovider.Instance, 0, len(nodes))
	for _, nd := range nodes {
		instances = append(instances, toInstance(nd))
	}
	return instances
}

// toInstance converts the given gsclient.Server to a
// cloudprovider.Instance
func toInstance(node gsclient.Server) cloudprovider.Instance {
	return cloudprovider.Instance{
		Id:     toProviderID(node.Properties.ObjectUUID),
		Status: toInstanceStatus(node.Properties.Status),
	}
}

// toInstanceStatus converts the given node status to a
// cloudprovider.InstanceStatus
func toInstanceStatus(nodeStatus string) *cloudprovider.InstanceStatus {
	if nodeStatus == "" {
		return nil
	}

	st := &cloudprovider.InstanceStatus{}
	switch nodeStatus {
	case "provisioning":
		st.State = cloudprovider.InstanceCreating
	case "active":
		st.State = cloudprovider.InstanceRunning
	default:
		st.ErrorInfo = &cloudprovider.InstanceErrorInfo{
			ErrorClass:   cloudprovider.OtherErrorClass,
			ErrorCode:    "no-code-gridscale",
			ErrorMessage: fmt.Sprintf("unknown node status: %s", nodeStatus),
		}
	}

	return st
}
