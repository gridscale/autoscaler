package gs

import (
	"testing"

	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func buildNodes(names ...string) []*apiv1.Node {
	nodes := make([]*apiv1.Node, 0, len(names))
	for _, name := range names {
		nodes = append(nodes, &apiv1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	return nodes
}

func nodeNames(nodes []*apiv1.Node) []string {
	names := make([]string, 0, len(nodes))
	for _, node := range nodes {
		names = append(names, node.Name)
	}
	return names
}

func TestSortNodesByIndex(t *testing.T) {
	nodes := buildNodes("node-pool0-10", "node-pool0-9", "custom", "node-pool0-1", "node-pool0-11", "node-pool0-2")
	SortNodesByIndex(nodes)
	assert.Equal(t, []string{"custom", "node-pool0-1", "node-pool0-2", "node-pool0-9", "node-pool0-10", "node-pool0-11"}, nodeNames(nodes))
}

func TestSliceWithoutZeroNode(t *testing.T) {
	nodes := buildNodes("node-pool0-0", "node-pool0-1", "node-pool0-10", "node-pool1-0")
	assert.Equal(t, []string{"node-pool0-1", "node-pool0-10"}, nodeNames(SliceWithoutZeroNode(nodes)))
}
