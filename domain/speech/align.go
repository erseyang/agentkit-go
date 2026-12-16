package speech

// AlignSpeakers 将批量高精度转写的说话人标签按时间重叠度回填至流式实时分段（纯函数）。
//
// 每个 realtime 分段取与之重叠时长最大的 batch 分段的 Speaker；
// 仅首尾相接（重叠为 0）不算重叠；找不到重叠时保留原 Speaker。
// 返回新切片，不修改入参。
func AlignSpeakers(realtime, batch []Segment) []Segment {
	if len(realtime) == 0 {
		return nil
	}
	out := make([]Segment, len(realtime))
	copy(out, realtime)
	for i := range out {
		var best Segment
		var bestOverlap int64
		for _, b := range batch {
			if b.Speaker == "" {
				continue
			}
			ov := int64(min(out[i].End, b.End) - max(out[i].Start, b.Start))
			if ov > bestOverlap {
				bestOverlap, best = ov, b
			}
		}
		if bestOverlap > 0 {
			out[i].Speaker = best.Speaker
		}
	}
	return out
}
