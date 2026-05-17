package broker

import (
	"strings"
	"sync"

	"github.com/anvit-dd/goldmq/internal/protocol"
)

type Node struct {
	Children map[string]*Node
	Plus     *Node
	Hash     *Node
	Subs     map[string]byte
}

type TopicRegistry struct {
	root *Node
	mu   sync.RWMutex
}

type TopicSnapshot struct {
	Filter      string          `json:"filter"`
	Subscribers map[string]byte `json:"subscribers"`
}

func (tr *TopicRegistry) Add(filter, clientID string, qos byte) error {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	if ok, err := protocol.ValidateFilter(filter); !ok {
		return err
	}

	parts := strings.Split(filter, "/")
	node := tr.root

	for i, part := range parts {
		switch part {
		case "+":
			if node.Plus == nil {
				node.Plus = NewNode()
			}
			node = node.Plus

		case "#":
			if node.Hash == nil {
				node.Hash = NewNode()
			}
			node = node.Hash
			node.Subs[clientID] = qos
			return nil

		default:
			if node.Children[part] == nil {
				node.Children[part] = NewNode()
			}
			node = node.Children[part]
		}

		if i == len(parts)-1 {
			node.Subs[clientID] = qos
		}
	}

	return nil
}

func (tr *TopicRegistry) RemoveClient(clientID string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	var dfs func(n *Node)
	dfs = func(n *Node) {
		if n == nil {
			return
		}

		delete(n.Subs, clientID)

		for _, child := range n.Children {
			dfs(child)
		}
		dfs(n.Plus)
		dfs(n.Hash)
	}

	dfs(tr.root)
}

func (tr *TopicRegistry) Remove(filter, clientID string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	parts := strings.Split(filter, "/")
	node := tr.root
	for _, part := range parts {
		switch part {
		case "+":
			node = node.Plus
		case "#":
			node = node.Hash
		default:
			node = node.Children[part]
		}
		if node == nil {
			return
		}
	}
	delete(node.Subs, clientID)
}

func (tr *TopicRegistry) Match(topic string) map[string]byte {
	tr.mu.RLock()
	defer tr.mu.RUnlock()

	parts := strings.Split(topic, "/")
	acc := make(map[string]byte)
	depthSearch(parts, 0, tr.root, acc)
	return acc
}

func (tr *TopicRegistry) Snapshot() []TopicSnapshot {
	tr.mu.RLock()
	defer tr.mu.RUnlock()
	var out []TopicSnapshot
	var dfs func(*Node, []string)
	dfs = func(n *Node, parts []string) {
		if n == nil {
			return
		}
		if len(n.Subs) > 0 {
			subs := map[string]byte{}
			for id, qos := range n.Subs {
				subs[id] = qos
			}
			filter := strings.Join(parts, "/")
			if filter == "" {
				filter = "/"
			}
			out = append(out, TopicSnapshot{Filter: filter, Subscribers: subs})
		}
		for part, child := range n.Children {
			dfs(child, append(parts, part))
		}
		dfs(n.Plus, append(parts, "+"))
		dfs(n.Hash, append(parts, "#"))
	}
	dfs(tr.root, nil)
	return out
}

func depthSearch(parts []string, index int, node *Node, subs map[string]byte) {
	if node == nil {
		return
	}

	if node.Hash != nil {
		for id, qos := range node.Hash.Subs {
			if cur, ok := subs[id]; !ok || qos > cur {
				subs[id] = qos
			}
		}
	}

	if index == len(parts) {
		for id, qos := range node.Subs {
			if cur, ok := subs[id]; !ok || qos > cur {
				subs[id] = qos
			}
		}
		return
	}

	part := parts[index]

	if child, ok := node.Children[part]; ok {
		depthSearch(parts, index+1, child, subs)
	}
	if node.Plus != nil {
		depthSearch(parts, index+1, node.Plus, subs)
	}
}

func NewNode() *Node {
	return &Node{
		Children: make(map[string]*Node),
		Subs:     make(map[string]byte),
	}
}

func CreateTopicRegistry() *TopicRegistry {
	return &TopicRegistry{
		root: NewNode(),
	}
}

func topicMatchesFilter(filter, topic string) bool {
	filterParts := strings.Split(filter, "/")
	topicParts := strings.Split(topic, "/")
	for i, part := range filterParts {
		if part == "#" {
			return i == len(filterParts)-1
		}
		if i >= len(topicParts) {
			return false
		}
		if part == "+" {
			continue
		}
		if part != topicParts[i] {
			return false
		}
	}
	return len(filterParts) == len(topicParts)
}
