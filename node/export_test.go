package node

// GossipsubTopics is the topics n joined in gossipsub, for the external tests.
func GossipsubTopics(n *Node) []string { return n.ps.GetTopics() }
