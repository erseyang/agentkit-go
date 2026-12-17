package capability

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strings"
	"sync"
)

// ErrSkillNotFound 表示找不到指定名称或版本的 Skill。
var ErrSkillNotFound = errors.New("capability: skill not found")

// Skill 是领域技能（“作业指导书 SOP”），来源于带版本的 SKILL.md。
//
// 渐进式披露：常驻上下文只放 Name + Description 目录索引，
// 模型通过内置 load_skill 工具按需拉取 Body；运行内锁定 Version 快照。
type Skill struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	Description string `json:"description"`
	Body        string `json:"body,omitempty"`
}

var skillNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// Validate 检查必填字段与名称格式（小写字母、数字、- 与 _，最长 64）。
func (s Skill) Validate() error {
	switch {
	case !skillNameRE.MatchString(s.Name):
		return fmt.Errorf("capability: invalid skill name %q", s.Name)
	case strings.TrimSpace(s.Version) == "":
		return fmt.Errorf("capability: skill %q: version is required", s.Name)
	case strings.TrimSpace(s.Description) == "":
		return fmt.Errorf("capability: skill %q: description is required", s.Name)
	}
	return nil
}

// ParseSkill 解析 SKILL.md：以 --- 包围的头部写 name / version / description
// （每行 key: value，值可加引号），其后为正文。
//
//	---
//	name: refund_policy
//	version: 1.2.0
//	description: 退款审核口径与红线
//	---
//	# 退款流程
//	...
func ParseSkill(data []byte) (Skill, error) {
	data = bytes.TrimPrefix(data, []byte("\ufeff"))
	text := strings.ReplaceAll(string(data), "\r\n", "\n")
	if !strings.HasPrefix(text, "---\n") {
		return Skill{}, errors.New("capability: SKILL.md must start with a --- header")
	}
	head, body, ok := strings.Cut(text[4:], "\n---")
	if !ok {
		return Skill{}, errors.New("capability: SKILL.md header is not closed")
	}
	// 结束分隔行之后的剩余部分（可能为空或以换行开头）。
	if i := strings.IndexByte(body, '\n'); i >= 0 {
		body = body[i+1:]
	} else {
		body = ""
	}
	var s Skill
	for _, line := range strings.Split(head, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			return Skill{}, fmt.Errorf("capability: invalid header line %q", line)
		}
		v = unquote(strings.TrimSpace(v))
		switch strings.TrimSpace(k) {
		case "name":
			s.Name = v
		case "version":
			s.Version = v
		case "description":
			s.Description = v
		}
	}
	s.Body = strings.TrimSpace(body)
	return s, s.Validate()
}

func unquote(v string) string {
	if len(v) >= 2 && (v[0] == '"' && v[len(v)-1] == '"' || v[0] == '\'' && v[len(v)-1] == '\'') {
		return v[1 : len(v)-1]
	}
	return v
}

// SkillProvider 是 Skill 的来源（embed.FS、配置中心等）。实现必须并发安全。
type SkillProvider interface {
	// Catalog 返回当前生效的 Skill 目录（Body 可以为空）。
	// 运行开始时调用一次并锁定版本，运行内不会再次调用。
	Catalog(ctx context.Context) ([]Skill, error)
	// Load 返回指定名称与版本的完整 Skill；不存在时返回 ErrSkillNotFound。
	// 热更新的实现应保留旧版本，保证进行中（含挂起后恢复）的运行读到一致的内容。
	Load(ctx context.Context, name, version string) (Skill, error)
}

// FSSkillProvider 从文件系统（通常是 embed.FS）读取 Skill，内容在创建时解析并固定。
type FSSkillProvider struct {
	skills map[string]Skill
}

var _ SkillProvider = (*FSSkillProvider)(nil)

// NewFSSkillProvider 读取 dir 下每个子目录中的 SKILL.md（dir/<任意名>/SKILL.md），
// 以及 dir 下直接存放的 *.md 文件。名称重复时报错。
func NewFSSkillProvider(fsys fs.FS, dir string) (*FSSkillProvider, error) {
	if dir == "" {
		dir = "."
	}
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, fmt.Errorf("capability: read skills dir: %w", err)
	}
	p := &FSSkillProvider{skills: map[string]Skill{}}
	for _, e := range entries {
		var file string
		switch {
		case e.IsDir():
			file = path.Join(dir, e.Name(), "SKILL.md")
			if _, err := fs.Stat(fsys, file); err != nil {
				continue
			}
		case strings.HasSuffix(e.Name(), ".md"):
			file = path.Join(dir, e.Name())
		default:
			continue
		}
		data, err := fs.ReadFile(fsys, file)
		if err != nil {
			return nil, fmt.Errorf("capability: read %s: %w", file, err)
		}
		s, err := ParseSkill(data)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		if _, dup := p.skills[s.Name]; dup {
			return nil, fmt.Errorf("capability: duplicate skill %q (%s)", s.Name, file)
		}
		p.skills[s.Name] = s
	}
	return p, nil
}

// Catalog 实现 SkillProvider。
func (p *FSSkillProvider) Catalog(context.Context) ([]Skill, error) {
	return sortedSkills(p.skills), nil
}

// Load 实现 SkillProvider。
func (p *FSSkillProvider) Load(_ context.Context, name, version string) (Skill, error) {
	s, ok := p.skills[name]
	if !ok || (version != "" && s.Version != version) {
		return Skill{}, fmt.Errorf("%w: %s@%s", ErrSkillNotFound, name, version)
	}
	return s, nil
}

// MemorySkillProvider 是可热更新的 Skill 提供方：Publish 发布新版本并设为生效版本，
// 旧版本保留以供进行中的运行读取。适合对接配置中心的灰度发布。
type MemorySkillProvider struct {
	mu       sync.RWMutex
	current  map[string]string           // name -> 生效版本
	versions map[string]map[string]Skill // name -> version -> skill
}

var _ SkillProvider = (*MemorySkillProvider)(nil)

// NewMemorySkillProvider 创建提供方并发布初始 Skill。
func NewMemorySkillProvider(skills ...Skill) (*MemorySkillProvider, error) {
	p := &MemorySkillProvider{current: map[string]string{}, versions: map[string]map[string]Skill{}}
	for _, s := range skills {
		if err := p.Publish(s); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// Publish 发布（或覆盖同版本的）Skill，并把它设为生效版本。
func (p *MemorySkillProvider) Publish(s Skill) error {
	if err := s.Validate(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.versions[s.Name] == nil {
		p.versions[s.Name] = map[string]Skill{}
	}
	p.versions[s.Name][s.Version] = s
	p.current[s.Name] = s.Version
	return nil
}

// Withdraw 把 Skill 从目录中下线（新运行不再看到），已发布的版本仍可被 Load。
func (p *MemorySkillProvider) Withdraw(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.current, name)
}

// Catalog 实现 SkillProvider。
func (p *MemorySkillProvider) Catalog(context.Context) ([]Skill, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	m := make(map[string]Skill, len(p.current))
	for name, v := range p.current {
		m[name] = p.versions[name][v]
	}
	return sortedSkills(m), nil
}

// Load 实现 SkillProvider。version 为空时返回生效版本。
func (p *MemorySkillProvider) Load(_ context.Context, name, version string) (Skill, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if version == "" {
		version = p.current[name]
	}
	s, ok := p.versions[name][version]
	if !ok {
		return Skill{}, fmt.Errorf("%w: %s@%s", ErrSkillNotFound, name, version)
	}
	return s, nil
}

func sortedSkills(m map[string]Skill) []Skill {
	out := make([]Skill, 0, len(m))
	for _, s := range m {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b Skill) int { return strings.Compare(a.Name, b.Name) })
	return out
}
