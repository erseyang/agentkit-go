package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"go.qbxhub.com/agentkit-go/core/speech"
	"go.qbxhub.com/agentkit-go/port"
)

// 默认值。
const (
	DefaultBaseURL    = "https://api.openai.com/v1"
	DefaultBatchModel = "gpt-4o-transcribe-diarize"
	// MaxFileBytes 是文件转写接口的上限（25MB）。
	MaxFileBytes = 25 << 20
)

// BatchConfig 是文件转写配置。
type BatchConfig struct {
	APIKey  string
	BaseURL string // 默认 DefaultBaseURL
	// Model 默认 gpt-4o-transcribe-diarize：目前唯一返回带时间与说话人分段的模型。
	Model string
	// KnownSpeakerNames / KnownSpeakerReferences 可选（最多 4 个）：已知说话人的名字与
	// 2~10 秒的参考音频（data URL），分段的 Speaker 会使用这些名字。
	KnownSpeakerNames      []string
	KnownSpeakerReferences []string
	Header                 http.Header
	HTTPClient             *http.Client
}

// Batch 实现 port.BatchTranscriber。
type Batch struct {
	cfg BatchConfig
}

var _ port.BatchTranscriber = (*Batch)(nil)

// NewBatch 创建文件转写客户端。
func NewBatch(cfg BatchConfig) (*Batch, error) {
	if cfg.APIKey == "" {
		return nil, errors.New("openai: APIKey is required")
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	if cfg.Model == "" {
		cfg.Model = DefaultBatchModel
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 10 * time.Minute}
	}
	return &Batch{cfg: cfg}, nil
}

// Capabilities 实现 port.BatchTranscriber。
func (b *Batch) Capabilities() speech.Capabilities { return speech.Capabilities{Diarization: true} }

type diarized struct {
	Text     string `json:"text"`
	Segments []struct {
		ID      string  `json:"id"`
		Start   float64 `json:"start"`
		End     float64 `json:"end"`
		Text    string  `json:"text"`
		Speaker string  `json:"speaker"`
	} `json:"segments"`
}

// Transcribe 实现 port.BatchTranscriber。audioURI 可以是 http(s) 地址（先下载再上传）、
// file:// 地址或本地路径；文件不超过 25MB。说话人标签为 A、B…，或 KnownSpeakerNames 中的名字。
// SpeakerCountMin / Max 不被该接口支持，会被忽略。
func (b *Batch) Transcribe(ctx context.Context, audioURI string, opts speech.BatchOptions) ([]speech.Segment, error) {
	name, data, err := b.load(ctx, audioURI)
	if err != nil {
		return nil, err
	}
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	fw, err := w.CreateFormFile("file", name)
	if err != nil {
		return nil, err
	}
	if _, err := fw.Write(data); err != nil {
		return nil, err
	}
	field := func(k, v string) { _ = w.WriteField(k, v) }
	field("model", b.cfg.Model)
	field("response_format", "diarized_json")
	field("chunking_strategy", "auto") // 超过 30 秒的音频必填
	if opts.Language != "" {
		field("language", opts.Language)
	}
	for _, n := range b.cfg.KnownSpeakerNames {
		field("known_speaker_names[]", n)
	}
	for _, r := range b.cfg.KnownSpeakerReferences {
		field("known_speaker_references[]", r)
	}
	if err := w.Close(); err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.cfg.BaseURL+"/audio/transcriptions", &body)
	if err != nil {
		return nil, err
	}
	for k, v := range b.cfg.Header {
		req.Header[k] = v
	}
	req.Header.Set("Authorization", "Bearer "+b.cfg.APIKey)
	req.Header.Set("Content-Type", w.FormDataContentType())
	resp, err := b.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("openai: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, fmt.Errorf("openai: read response: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error *APIError `json:"error"`
		}
		if json.Unmarshal(raw, &e) == nil && e.Error != nil {
			return nil, e.Error
		}
		return nil, fmt.Errorf("openai: http %d: %s", resp.StatusCode, strings.TrimSpace(string(raw[:min(len(raw), 512)])))
	}
	var out diarized
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("openai: decode response: %w", err)
	}
	segs := make([]speech.Segment, 0, len(out.Segments))
	for _, s := range out.Segments {
		segs = append(segs, speech.Segment{
			ID:      s.ID,
			Start:   seconds(s.Start),
			End:     seconds(s.End),
			Text:    strings.TrimSpace(s.Text),
			Speaker: s.Speaker,
			Final:   true,
		})
	}
	return segs, nil
}

func seconds(f float64) time.Duration { return time.Duration(f * float64(time.Second)) }

// load 读取音频：http(s) 下载、file:// 或本地路径。
func (b *Batch) load(ctx context.Context, uri string) (string, []byte, error) {
	u, err := url.Parse(uri)
	if err == nil && (u.Scheme == "http" || u.Scheme == "https") {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, uri, nil)
		if err != nil {
			return "", nil, err
		}
		resp, err := b.cfg.HTTPClient.Do(req)
		if err != nil {
			return "", nil, fmt.Errorf("openai: download audio: %w", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return "", nil, fmt.Errorf("openai: download audio: http %d", resp.StatusCode)
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, MaxFileBytes+1))
		if err != nil {
			return "", nil, err
		}
		return checkSize(path.Base(u.Path), data)
	}
	p := uri
	if err == nil && u.Scheme == "file" {
		p = u.Path
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return "", nil, fmt.Errorf("openai: read audio: %w", err)
	}
	return checkSize(path.Base(p), data)
}

func checkSize(name string, data []byte) (string, []byte, error) {
	if len(data) > MaxFileBytes {
		return "", nil, fmt.Errorf("openai: audio exceeds %d bytes; split or compress it first", MaxFileBytes)
	}
	if name == "" || name == "." || name == "/" || !strings.Contains(name, ".") {
		name = "audio.wav" // 接口依据扩展名识别格式
	}
	return name, data, nil
}
