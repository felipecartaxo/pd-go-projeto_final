package topiclist

import (
	"fmt"
	"strings"
)

// Parse returns a single topic or a comma-separated topic list. The two forms
// are mutually exclusive to keep command-line selection unambiguous.
func Parse(single, multiple string) ([]string, error) {
	if single != "" && multiple != "" {
		return nil, fmt.Errorf("use either -topic or -topics, not both")
	}
	if multiple == "" {
		if single == "" {
			return nil, fmt.Errorf("a topic is required with -topic or -topics")
		}
		return []string{single}, nil
	}

	parts := strings.Split(multiple, ",")
	topics := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		topic := strings.TrimSpace(part)
		if topic == "" {
			return nil, fmt.Errorf("-topics contains an empty topic")
		}
		if _, exists := seen[topic]; exists {
			return nil, fmt.Errorf("-topics contains duplicate topic %q", topic)
		}
		seen[topic] = struct{}{}
		topics = append(topics, topic)
	}
	return topics, nil
}
