package node

import "fmt"

// GossipsubTopics is the topics n joined in gossipsub, for the external tests.
func GossipsubTopics(n *Node) []string { return n.ps.GetTopics() }

func WoofStats(n *Node, topic string) string {
	if wt := n.woof[topic]; wt != nil {
		return fmt.Sprintf("%+v", wt.w.Stats())
	}
	return "no woof topic"
}
