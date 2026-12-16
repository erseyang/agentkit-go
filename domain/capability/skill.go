package capability

// Skill 是领域技能（“作业指导书 SOP”），来源于带版本的 SKILL.md。
//
// 渐进式披露（M3）：常驻上下文只放 Name + Description 目录索引，
// 模型通过内置 load_skill 工具按需拉取 Body；Run 内锁定 Version 快照。
type Skill struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	Description string `json:"description"`
	Body        string `json:"body,omitempty"`
}
