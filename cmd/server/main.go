package main

import (
	"BinGo/internal/api"
	"BinGo/internal/binlog"
	"BinGo/internal/cli"
	"BinGo/internal/config"
	"BinGo/internal/db"
	"BinGo/internal/job"
	"BinGo/internal/logger"
	"BinGo/internal/web"
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func main() {

	ctx, _ := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)

	logger.Init()

	cli.Init()

	err := config.Init()
	if err != nil {
		os.Exit(5)
	}

	oldLevel := logger.SetLevel(config.Main.Log.Level)
	if oldLevel == "" {
		os.Exit(5)
	}

	err = db.Init()
	if err != nil {
		os.Exit(5)
	}

	err = job.Init()
	if err != nil {
		os.Exit(5)
	}

	// 初始化并启动 Binlog 同步（上游 -> 下游），放在 main，不占用路由层
	binlogCfg := config.Main.Binlog
	svc := binlog.NewService(binlog.ReplicatorConfig{
		ServerID: binlogCfg.ServerID,
		Host:     binlogCfg.Host,
		Port:     binlogCfg.Port,
		User:     binlogCfg.User,
		Password: binlogCfg.Password,
		Flavor:   binlogCfg.Flavor,
		GTID:     binlogCfg.GTID,
		Filename: binlogCfg.Filename,
		Position: binlogCfg.Position,
	})
	if config.Main.Downstream.MySQL.Enable {
		sink, err := binlog.NewMySQLSink(binlog.MySQLSinkConfig{DSN: config.Main.Downstream.MySQL.DSN})
		if err != nil {
			slog.Error("init downstream mysql sink error", slog.Any("error", err))
			os.Exit(5)
		}
		svc.AddSink(sink)
	}
	svc.Start(ctx)

	// Ignore errors; 出错自动os.Exit(5)
	web.Run(ctx, api.Router)
}
