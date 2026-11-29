package topiclist

import (
	"reflect"
	"testing"
)

func TestParse(t *testing.T) {
	tests := []struct {
		name   string
		single string
		multi  string
		want   []string
	}{
		{name: "backward compatible single topic", single: "auction", want: []string{"auction"}},
		{name: "comma separated topics are trimmed", multi: " auction, bids , results ", want: []string{"auction", "bids", "results"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Parse(tt.single, tt.multi)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("Parse() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseRejectsAmbiguousOrInvalidTopicLists(t *testing.T) {
	tests := []struct {
		name   string
		single string
		multi  string
	}{
		{name: "neither form supplied"},
		{name: "both forms supplied", single: "auction", multi: "bids"},
		{name: "empty list item", multi: "auction,,bids"},
		{name: "duplicate topic", multi: "auction,bids,auction"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Parse(tt.single, tt.multi); err == nil {
				t.Fatal("Parse() error = nil, want validation error")
			}
		})
	}
}
