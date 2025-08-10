package binlog

import (
	"database/sql"
	"fmt"
	"strings"

	_ "github.com/go-sql-driver/mysql"
)

// MySQLSink applies row events into a downstream MySQL instance.
// 约束：要求上游 binlog_row_image=FULL，简化处理。
type MySQLSink struct {
	db *sql.DB
}

type MySQLSinkConfig struct {
	DSN string // e.g. user:pass@tcp(127.0.0.1:3306)/
}

func NewMySQLSink(cfg MySQLSinkConfig) (*MySQLSink, error) {
	db, err := sql.Open("mysql", cfg.DSN)
	if err != nil {
		return nil, err
	}
	if err = db.Ping(); err != nil {
		return nil, err
	}
	return &MySQLSink{db: db}, nil
}

func (s *MySQLSink) Consume(evt Event) error {
	if evt.Database == "" || evt.Table == "" {
		return nil
	}
	switch evt.Type {
	case EventInsert:
		return s.applyInsert(evt)
	case EventUpdate:
		return s.applyUpdate(evt)
	case EventDelete:
		return s.applyDelete(evt)
	default:
		return nil
	}
}

func (s *MySQLSink) applyInsert(evt Event) error {
	// 假设 rows 中是完整列顺序值（FULL），无法得知列名，这里走 VALUES 位置占位
	// 建议下游目标表结构与上游一致，且 session 选择正确的 DB。
	if _, err := s.db.Exec("USE `" + evt.Database + "`"); err != nil {
		return err
	}
	placeholders := func(n int) string {
		ps := make([]string, n)
		for i := range ps {
			ps[i] = "?"
		}
		return strings.Join(ps, ",")
	}
	for _, row := range evt.Rows {
		query := fmt.Sprintf("INSERT INTO `%s` VALUES (%s)", evt.Table, placeholders(len(row)))
		if _, err := s.db.Exec(query, row...); err != nil {
			return err
		}
	}
	return nil
}

func (s *MySQLSink) applyDelete(evt Event) error {
	if _, err := s.db.Exec("USE `" + evt.Database + "`"); err != nil {
		return err
	}
	// 简化：假设第一列为主键
	for _, row := range evt.Rows {
		if len(row) == 0 {
			continue
		}
		query := fmt.Sprintf("DELETE FROM `%s` WHERE 1=1 AND `%s`.`id`=?", evt.Table, evt.Table)
		// 这里默认 id 为第一列，生产需要基于主键/唯一键构造条件。
		if _, err := s.db.Exec(query, row[0]); err != nil {
			return err
		}
	}
	return nil
}

func (s *MySQLSink) applyUpdate(evt Event) error {
	if _, err := s.db.Exec("USE `" + evt.Database + "`"); err != nil {
		return err
	}
	// 简化：UPDATE 视为先 DELETE 后 INSERT（幂等性差，但实现简单）。
	if err := s.applyDelete(Event{Database: evt.Database, Table: evt.Table, Rows: evt.Rows}); err != nil {
		return err
	}
	return s.applyInsert(Event{Database: evt.Database, Table: evt.Table, Rows: evt.Rows})
}
