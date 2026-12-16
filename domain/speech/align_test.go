package speech

import (
	"testing"
	"time"
)

func seg(start, end int, speaker string) Segment {
	return Segment{Start: time.Duration(start) * time.Millisecond, End: time.Duration(end) * time.Millisecond, Speaker: speaker}
}

func TestAlignSpeakers(t *testing.T) {
	tests := []struct {
		name     string
		realtime []Segment
		batch    []Segment
		want     []string
	}{
		{"empty realtime", nil, []Segment{seg(0, 100, "A")}, nil},
		{"empty batch", []Segment{seg(0, 100, "")}, nil, []string{""}},
		{"full overlap", []Segment{seg(0, 100, "")}, []Segment{seg(0, 100, "A")}, []string{"A"}},
		{"max overlap wins", []Segment{seg(0, 100, "")}, []Segment{seg(0, 30, "A"), seg(30, 100, "B")}, []string{"B"}},
		{"touching boundary is not overlap", []Segment{seg(100, 200, "")}, []Segment{seg(0, 100, "A")}, []string{""}},
		{"silence gap keeps original", []Segment{seg(500, 600, "x")}, []Segment{seg(0, 100, "A"), seg(800, 900, "B")}, []string{"x"}},
		{"multiple segments", []Segment{seg(0, 50, ""), seg(60, 120, "")}, []Segment{seg(0, 55, "A"), seg(55, 130, "B")}, []string{"A", "B"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := append([]Segment(nil), tt.realtime...)
			got := AlignSpeakers(in, tt.batch)
			if len(got) != len(tt.want) {
				t.Fatalf("len = %d, want %d", len(got), len(tt.want))
			}
			for i := range got {
				if got[i].Speaker != tt.want[i] {
					t.Errorf("[%d] speaker = %q, want %q", i, got[i].Speaker, tt.want[i])
				}
			}
			for i := range in {
				if in[i] != tt.realtime[i] {
					t.Errorf("input mutated at %d", i)
				}
			}
		})
	}
}
