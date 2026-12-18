package qwen

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/port"
)

// 默认值。
const (
	DefaultBaseURL    = "https://dashscope.aliyuncs.com"
	DefaultBatchModel = "paraformer-v2"
)

// BatchConfig 是录音文件识别配置。
type BatchConfig struct {
	APIKey string
	// BaseURL 默认 DefaultBaseURL；工作空间专属地址形如
	// https://{WorkspaceId}.cn-beijing.maas.aliyuncs.com。
	BaseURL   string
	Model     string
	Workspace string
	// VocabularyID 可选：热词表 ID。
	VocabularyID string
	// Parameters 追加 / 覆盖提交任务的 parameters（如 disfluency_removal_enabled、channel_id）。
	Parameters map[string]any
	// PollInterval 是轮询间隔，默认 1 秒。
	PollInterval time.Duration
	HTTPClient   *http.Client
}

// Batch 实现 port.BatchTranscriber。
type Batch struct {
	cfg BatchConfig
}

var _ port.BatchTranscriber = (*Batch)(nil)

// NewBatch 创建录音文件识别客户端。
func NewBatch(cfg BatchConfig) (*Batch, error) {
	if cfg.APIKey == "" {
		return nil, errors.New("qwen: APIKey is required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.Model == "" {
		cfg.Model = DefaultBatchModel
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	return &Batch{cfg: cfg}, nil
}

// Capabilities 实现 port.BatchTranscriber。
func (b *Batch) Capabilities() speech.Capabilities {
	return speech.Capabilities{Diarization: true}
}

type taskOutput struct {
	TaskID     string `json:"task_id"`
	TaskStatus string `json:"task_status"`
	Code       string `json:"code"`
	Message    string `json:"message"`
	Results    []struct {
		FileURL          string `json:"file_url"`
		TranscriptionURL string `json:"transcription_url"`
		SubtaskStatus    string `json:"subtask_status"`
		Code             string `json:"code"`
		Message          string `json:"message"`
	} `json:"results"`
}

type taskResponse struct {
	Output    taskOutput `json:"output"`
	RequestID string     `json:"request_id"`
	Code      string     `json:"code"`
	Message   string     `json:"message"`
}

type transcription struct {
	Transcripts []struct {
		ChannelID int `json:"channel_id"`
		Sentences []struct {
			BeginTime  int64  `json:"begin_time"`
			EndTime    int64  `json:"end_time"`
			Text       string `json:"text"`
			SentenceID int    `json:"sentence_id"`
			SpeakerID  *int   `json:"speaker_id"`
		} `json:"sentences"`
	} `json:"transcripts"`
}

// Transcribe 实现 port.BatchTranscriber：提交异步任务、轮询至完成并下载结果。
// audioURI 须是服务端可访问的 HTTP(S) 地址（如对象存储预签名 URL）。
// 开启说话人分离时，Segment.Speaker 形如 "spk0"、"spk1"。
func (b *Batch) Transcribe(ctx context.Context, audioURI string, opts speech.BatchOptions) ([]speech.Segment, error) {
	params := map[string]any{}
	if opts.Language != "" {
		params["language_hints"] = []string{opts.Language}
	}
	if opts.Diarization {
		params["diarization_enabled"] = true
		if n := max(opts.SpeakerCountMax, opts.SpeakerCountMin); n >= 2 {
			params["speaker_count"] = n
		}
	}
	if b.cfg.VocabularyID != "" {
		params["vocabulary_id"] = b.cfg.VocabularyID
	}
	for k, v := range b.cfg.Parameters {
		params[k] = v
	}
	body := map[string]any{"model": b.cfg.Model, "input": map[string]any{"file_urls": []string{audioURI}}, "parameters": params}
	var submit taskResponse
	if err := b.do(ctx, http.MethodPost, b.cfg.BaseURL+"/api/v1/services/audio/asr/transcription", body, true, &submit); err != nil {
		return nil, err
	}
	if submit.Output.TaskID == "" {
		return nil, fmt.Errorf("qwen: submit returned no task_id (%s %s)", submit.Code, submit.Message)
	}

	out, err := b.wait(ctx, submit.Output.TaskID)
	if err != nil {
		return nil, err
	}
	if len(out.Results) == 0 {
		return nil, errors.New("qwen: task succeeded without results")
	}
	res := out.Results[0]
	if res.SubtaskStatus != "SUCCEEDED" {
		return nil, &APIError{Code: res.Code, Message: res.Message}
	}
	var tr transcription
	if err := b.do(ctx, http.MethodGet, res.TranscriptionURL, nil, false, &tr); err != nil {
		return nil, fmt.Errorf("qwen: download transcription: %w", err)
	}
	var segs []speech.Segment
	for _, t := range tr.Transcripts {
		for _, s := range t.Sentences {
			seg := speech.Segment{
				ID:    fmt.Sprintf("c%d-%d", t.ChannelID, s.SentenceID),
				Start: time.Duration(s.BeginTime) * time.Millisecond,
				End:   time.Duration(s.EndTime) * time.Millisecond,
				Text:  s.Text,
				Final: true,
			}
			if s.SpeakerID != nil {
				seg.Speaker = fmt.Sprintf("spk%d", *s.SpeakerID)
			}
			segs = append(segs, seg)
		}
	}
	slices.SortStableFunc(segs, func(a, b speech.Segment) int { return int(a.Start - b.Start) })
	return segs, nil
}

// wait 轮询任务直到成功、失败或 ctx 结束。
func (b *Batch) wait(ctx context.Context, taskID string) (*taskOutput, error) {
	url := b.cfg.BaseURL + "/api/v1/tasks/" + taskID
	method := http.MethodGet
	for {
		var resp taskResponse
		err := b.do(ctx, method, url, nil, true, &resp)
		var se *statusError
		if errors.As(err, &se) && se.status == http.StatusMethodNotAllowed && method == http.MethodGet {
			method = http.MethodPost // 文档示例两种方法都有出现，按服务端要求切换
			continue
		}
		if err != nil {
			return nil, err
		}
		switch resp.Output.TaskStatus {
		case "SUCCEEDED":
			return &resp.Output, nil
		case "PENDING", "RUNNING", "":
		default:
			code, msg := resp.Output.Code, resp.Output.Message
			if code == "" {
				code = resp.Output.TaskStatus
			}
			return nil, &APIError{Code: code, Message: msg}
		}
		select {
		case <-time.After(b.cfg.PollInterval):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

type statusError struct {
	status int
	body   string
}

func (e *statusError) Error() string { return fmt.Sprintf("qwen: http %d: %s", e.status, e.body) }

func (b *Batch) do(ctx context.Context, method, url string, in any, auth bool, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	if auth {
		req.Header.Set("Authorization", "Bearer "+b.cfg.APIKey)
		if b.cfg.Workspace != "" {
			req.Header.Set("X-DashScope-WorkSpace", b.cfg.Workspace)
		}
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-DashScope-Async", "enable")
	}
	resp, err := b.cfg.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("qwen: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return fmt.Errorf("qwen: read response: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		var e taskResponse
		if resp.StatusCode != http.StatusMethodNotAllowed && json.Unmarshal(raw, &e) == nil && e.Code != "" {
			return &APIError{Code: e.Code, Message: e.Message}
		}
		return &statusError{status: resp.StatusCode, body: strings.TrimSpace(string(raw[:min(len(raw), 512)]))}
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("qwen: decode response: %w", err)
	}
	return nil
}
