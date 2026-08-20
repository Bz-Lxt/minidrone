// MiniDrone —— 自研轻量级 CI/CD 自动化流水线系统。
//
// 功能：YAML 定义多阶段流水线、Docker 容器化隔离执行、DAG 调度串并行编排、
// GitHub/GitLab Webhook 自动触发、WebUI 实时状态与日志。
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Bz-Lxt/minidrone/executor"
	"github.com/Bz-Lxt/minidrone/pipeline"
	"github.com/Bz-Lxt/minidrone/scheduler"
	"github.com/Bz-Lxt/minidrone/server"
	"github.com/Bz-Lxt/minidrone/store"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	addr := flag.String("addr", envOr("MINIDRONE_ADDR", ":8080"), "HTTP 监听地址")
	pipelinesDir := flag.String("pipelines", envOr("MINIDRONE_PIPELINES_DIR", "pipelines"), "流水线 YAML 目录")
	workers := flag.Int("workers", 4, "并行构建数")
	maxStages := flag.Int("max-parallel-stages", 8, "单构建内并行阶段数")
	githubSecret := flag.String("github-secret", os.Getenv("MINIDRONE_GITHUB_SECRET"), "GitHub Webhook Secret")
	gitlabToken := flag.String("gitlab-token", os.Getenv("MINIDRONE_GITLAB_TOKEN"), "GitLab Webhook Token")
	verbose := flag.Bool("v", os.Getenv("MINIDRONE_LOG_LEVEL") == "debug", "debug 日志")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 执行引擎（Docker 官方 Go SDK）
	exec, err := executor.NewDocker()
	if err != nil {
		slog.Error("Docker 客户端初始化失败", "err", err)
		os.Exit(1)
	}
	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	if err := exec.Ping(pingCtx); err != nil {
		slog.Warn("Docker 守护进程暂不可用，构建执行将失败", "err", err)
	} else {
		slog.Info("Docker 守护进程连接正常")
	}
	pingCancel()

	// 存储 + 调度器
	st := store.New()
	sch := scheduler.New(exec, st, scheduler.Options{
		Workers:           *workers,
		MaxParallelStages: *maxStages,
	})
	sch.Start(ctx)

	// 加载流水线定义目录
	pipelines, err := pipeline.LoadDir(*pipelinesDir)
	for _, p := range pipelines {
		st.PutPipeline(p)
		slog.Info("已加载流水线", "name", p.Name, "stages", len(p.Stages))
	}
	if err != nil {
		slog.Warn("流水线目录加载存在错误", "err", err)
	}

	// HTTP 服务（API + WebUI + Webhook）
	srv := server.New(server.Options{
		Addr:         *addr,
		Store:        st,
		Scheduler:    sch,
		GitHubSecret: *githubSecret,
		GitLabToken:  *gitlabToken,
	})

	if err := srv.Start(ctx); err != nil {
		slog.Error("HTTP 服务异常退出", "err", err)
	}
	sch.Stop()
	slog.Info("MiniDrone 已退出")
}
