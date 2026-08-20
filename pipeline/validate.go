package pipeline

import "fmt"

// Validate 校验流水线定义的合法性：
// 必填字段、阶段名唯一、depends_on 引用存在、DAG 无环。
func Validate(p *Pipeline) error {
	if p.Name == "" {
		return fmt.Errorf("流水线缺少 name 字段")
	}
	if len(p.Stages) == 0 {
		return fmt.Errorf("流水线 %q 至少需要一个 stage", p.Name)
	}

	seen := make(map[string]bool, len(p.Stages))
	for i := range p.Stages {
		st := &p.Stages[i]
		if st.Name == "" {
			return fmt.Errorf("第 %d 个 stage 缺少 name 字段", i+1)
		}
		if seen[st.Name] {
			return fmt.Errorf("stage 名 %q 重复", st.Name)
		}
		seen[st.Name] = true
		if len(st.Steps) == 0 {
			return fmt.Errorf("stage %q 至少需要一个 step", st.Name)
		}
		for j := range st.Steps {
			sp := &st.Steps[j]
			if sp.Name == "" {
				return fmt.Errorf("stage %q 的第 %d 个 step 缺少 name 字段", st.Name, j+1)
			}
			if sp.Image == "" {
				return fmt.Errorf("step %q 缺少 image 字段", sp.Name)
			}
			if len(sp.Commands) == 0 {
				return fmt.Errorf("step %q 缺少 commands 字段", sp.Name)
			}
		}
	}

	for _, st := range p.Stages {
		for _, dep := range st.DependsOn {
			if dep == st.Name {
				return fmt.Errorf("stage %q 不能依赖自身", st.Name)
			}
			if !seen[dep] {
				return fmt.Errorf("stage %q 依赖了不存在的 stage %q", st.Name, dep)
			}
		}
	}

	if cycle := findCycle(p.Stages); cycle != nil {
		return fmt.Errorf("stage 依赖存在环: %v", cycle)
	}
	return nil
}

// findCycle 用三色标记 DFS 检测 DAG 中的环，返回构成环的路径（无环返回 nil）。
func findCycle(stages []Stage) []string {
	const (
		white = iota // 未访问
		gray         // 访问中（在当前 DFS 栈上）
		black        // 已完成
	)
	color := make(map[string]int, len(stages))
	index := make(map[string]*Stage, len(stages))
	for i := range stages {
		index[stages[i].Name] = &stages[i]
	}

	var stack []string
	var cycle []string
	var dfs func(name string) bool
	dfs = func(name string) bool {
		color[name] = gray
		stack = append(stack, name)
		for _, dep := range index[name].DependsOn {
			switch color[dep] {
			case gray:
				// 找到环：截取栈中从 dep 开始的部分
				for i, n := range stack {
					if n == dep {
						cycle = append(append([]string{}, stack[i:]...), dep)
						return true
					}
				}
			case white:
				if dfs(dep) {
					return true
				}
			}
		}
		stack = stack[:len(stack)-1]
		color[name] = black
		return false
	}

	for _, st := range stages {
		if color[st.Name] == white {
			if dfs(st.Name) {
				return cycle
			}
		}
	}
	return nil
}
