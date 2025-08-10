package main

import (
	"BinGo/internal/api"
	"BinGo/internal/cli"
	"BinGo/internal/config"
	"BinGo/internal/db"
	"BinGo/internal/job"
	"BinGo/internal/logger"
	"BinGo/internal/web"
	"context"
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

	// Ignore errors; 出错自动os.Exit(5)
	web.Run(ctx, api.Router)
}
