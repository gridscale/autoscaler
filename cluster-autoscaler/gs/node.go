package gs

import (
	"sort"
	"strconv"
	"strings"

	apiv1 "k8s.io/api/core/v1"
)

// IsFirstPoolNode wraps IsFirstPoolNodeName
func IsFirstPoolNode(node *apiv1.Node) bool {
	return IsFirstPoolNodeName(node.Name)
}

// IsFirstPoolNodeName returns true if the given node name indicates that this node
// is the first node in its node pool.
func IsFirstPoolNodeName(nodeName string) bool {
	return strings.HasSuffix(nodeName, "-0")
}

// MapWithoutZeroNode removes elements whose node is the first node of its pool.
func MapWithoutZeroNode[V any](in map[string]V) map[string]V {
	out := make(map[string]V)
	for k, v := range in {
		if IsFirstPoolNodeName(k) {
			continue
		}
		out[k] = v
	}
	return out
}

// SliceWithoutZeroNode removes elements whose node is the first node of its pool.
func SliceWithoutZeroNode(in []*apiv1.Node) []*apiv1.Node {
	out := make([]*apiv1.Node, 0, len(in))
	for _, node := range in {
		if IsFirstPoolNodeName(node.Name) {
			continue
		}
		out = append(out, node)
	}
	return out
}

// nodeIndex returns the index of the node in its pool, e.g. 10 for "node-pool0-10".
func nodeIndex(nodeName string) (int, bool) {
	index, err := strconv.Atoi(nodeName[strings.LastIndex(nodeName, "-")+1:])
	return index, err == nil
}

// SortNodesByIndex sorts the nodes of one pool by their index. GSK always removes the nodes with the
// highest index. Comparing names alphabetically is not enough, it would put "pool-10" before "pool-9".
// Nodes without an index are sorted by name and come first, so they are the last ones to be removed.
func SortNodesByIndex(nodes []*apiv1.Node) {
	sort.Slice(nodes, func(i, j int) bool {
		iIndex, iOk := nodeIndex(nodes[i].Name)
		jIndex, jOk := nodeIndex(nodes[j].Name)
		if iOk != jOk {
			return jOk
		}
		if iOk && iIndex != jIndex {
			return iIndex < jIndex
		}
		return strings.ToLower(nodes[i].Name) < strings.ToLower(nodes[j].Name)
	})
}
