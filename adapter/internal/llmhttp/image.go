package llmhttp

import (
	"encoding/base64"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"go.qbxhub.com/agentkit-go/core/conversation"
)

// Image 是解析后的图片：URL 非空表示远程地址，否则 Data 为内联内容。
type Image struct {
	URL      string
	MIMEType string // 远程地址且无法判断时为空
	Data     []byte
}

// ParseImage 解析图片内容，支持内联数据、data: URL 与远程地址。
func ParseImage(p conversation.ContentPart) (Image, error) {
	img := Image{URL: p.URL, MIMEType: p.MIMEType, Data: p.Data}
	if rest, ok := strings.CutPrefix(p.URL, "data:"); ok {
		meta, payload, ok := strings.Cut(rest, ",")
		if !ok {
			return img, errors.New("invalid data URL in image part")
		}
		mime, isB64 := strings.CutSuffix(meta, ";base64")
		var err error
		if isB64 {
			img.Data, err = base64.StdEncoding.DecodeString(payload)
		} else {
			var s string
			s, err = url.PathUnescape(payload)
			img.Data = []byte(s)
		}
		if err != nil {
			return img, errors.New("invalid data URL in image part")
		}
		img.URL = ""
		if mime, _, _ = strings.Cut(mime, ";"); mime != "" {
			img.MIMEType = mime
		}
	}
	if img.URL != "" {
		return img, nil
	}
	if len(img.Data) == 0 {
		return img, errors.New("image part has neither URL nor Data")
	}
	if img.MIMEType == "" {
		img.MIMEType = "image/png"
		if t := http.DetectContentType(img.Data); strings.HasPrefix(t, "image/") {
			img.MIMEType = t
		}
	}
	return img, nil
}
