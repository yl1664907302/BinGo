package config

import (
	"BinGo/internal/cli"
	"log/slog"
	"os"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Log struct {
		Level string `yaml:"level"`
	} `yaml:"log"`
	Web struct {
		Address string `yaml:"address"`
	} `yaml:"web"`
	DB struct {
		ConnStr string `yaml:"conn_str"`
	} `yaml:"db"`
	Binlog struct {
		ServerID uint32 `yaml:"server_id"`
		Host     string `yaml:"host"`
		Port     uint16 `yaml:"port"`
		User     string `yaml:"user"`
		Password string `yaml:"password"`
		Flavor   string `yaml:"flavor"`
		GTID     string `yaml:"gtid"`
		Filename string `yaml:"filename"`
		Position uint32 `yaml:"position"`
		Channel  int    `yaml:"channel_size"`
	} `yaml:"binlog"`
	Downstream struct {
		MySQL struct {
			DSN    string `yaml:"dsn"`
			Enable bool   `yaml:"enable"`
		} `yaml:"mysql"`
	} `yaml:"downstream"`
	Job map[string]struct {
		Cron string `yaml:"cron"`
	} `yaml:"job"`
}

var Main = &Config{}

func Init() error {
	yamlData, err := os.ReadFile(cli.ConfigFilePath)
	if err != nil {
		slog.Error("read config file error", slog.Any("error", err))
		return err
	}

	err = yaml.Unmarshal(yamlData, Main)
	if err != nil {
		slog.Error("yaml unmarshal error", slog.Any("error", err))
		return err
	}
	slog.Info("load config successfully", slog.Any("config", Main))
	return nil
}
