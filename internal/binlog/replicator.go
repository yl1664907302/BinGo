package binlog

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	_ "github.com/go-sql-driver/mysql"
)

// ReplicatorConfig contains MySQL connection and starting position.
type ReplicatorConfig struct {
	ServerID uint32
	Host     string
	Port     uint16
	User     string
	Password string
	Flavor   string // "mysql" or "mariadb"
	GTID     string // optional
	Filename string // when GTID is empty
	Position uint32 // when GTID is empty
}

// Replicator pulls binlog from MySQL and pushes serialized events to the sink.
type Replicator struct {
	cfg      ReplicatorConfig
	syncer   *replication.BinlogSyncer
	tableMap map[uint64]struct{ schema, table string }
	lastFile atomic.Pointer[string]
	lastPos  atomic.Uint32
	onEvent  func(Event)
}

func NewReplicator(cfg ReplicatorConfig, onEvent func(Event)) *Replicator {
	return &Replicator{
		cfg:      cfg,
		tableMap: make(map[uint64]struct{ schema, table string }),
		onEvent:  onEvent,
	}
}

func (r *Replicator) Start(ctx context.Context) error {
	s := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{
		ServerID:        r.cfg.ServerID,
		Flavor:          r.cfg.Flavor,
		Host:            r.cfg.Host,
		Port:            r.cfg.Port,
		User:            r.cfg.User,
		Password:        r.cfg.Password,
		UseDecimal:      true,
		RawModeEnabled:  false, // decode rows for MVP
		HeartbeatPeriod: 6 * time.Second,
		ReadTimeout:     12 * time.Second,
		SemiSyncEnabled: false,
	})
	r.syncer = s

	var streamer *replication.BinlogStreamer
	var err error
	if r.cfg.GTID != "" {
		var gs mysql.GTIDSet
		gs, err = mysql.ParseGTIDSet(r.cfg.Flavor, r.cfg.GTID)
		if err != nil {
			return err
		}
		streamer, err = s.StartSyncGTID(gs)
	} else {
		// 如果未提供文件与位置，则自动获取当前最新位点
		filename := r.cfg.Filename
		position := r.cfg.Position
		if filename == "" && position == 0 {
			if f, p, e := queryMasterStatus(r.cfg); e == nil {
				filename, position = f, p
			} else {
				return e
			}
		}
		streamer, err = s.StartSync(mysql.Position{Name: filename, Pos: position})
	}
	if err != nil {
		return err
	}

	for {
		ev, err := streamer.GetEvent(ctx)
		if err != nil {
			return err
		}

		switch e := ev.Event.(type) {
		case *replication.RotateEvent:
			name := string(e.NextLogName)
			r.lastFile.Store(&name)
			r.lastPos.Store(uint32(e.Position))
		case *replication.TableMapEvent:
			r.tableMap[e.TableID] = struct{ schema, table string }{
				schema: string(e.Schema),
				table:  string(e.Table),
			}
		case *replication.RowsEvent:
			meta := r.tableMap[e.TableID]
			evt := Event{
				Database:  meta.schema,
				Table:     meta.table,
				Timestamp: nowUnix(),
				Filename:  r.CurrentFilename(),
				Position:  r.CurrentPosition(),
			}
			switch ev.Header.EventType {
			case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
				evt.Type = EventInsert
				evt.Rows = toAnyRows(e.Rows)
			case replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2:
				evt.Type = EventUpdate
				evt.Rows = toAnyRows(e.Rows)
			case replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
				evt.Type = EventDelete
				evt.Rows = toAnyRows(e.Rows)
			default:
				evt.Type = EventOther
			}
			if r.onEvent != nil {
				r.onEvent(evt)
			}
		default:
			// ignore other events in MVP
		}

		// Track current position from header if available
		if ev.Header != nil {
			r.lastPos.Store(ev.Header.LogPos)
		}
	}
}

func (r *Replicator) Close() error {
	if r.syncer != nil {
		r.syncer.Close()
	}
	return nil
}

func toAnyRows(rows [][]any) [][]any { return rows }

func (r *Replicator) CurrentFilename() string {
	p := r.lastFile.Load()
	if p == nil {
		return r.cfg.Filename
	}
	return *p
}

func (r *Replicator) CurrentPosition() uint32 {
	pos := r.lastPos.Load()
	if pos == 0 {
		return r.cfg.Position
	}
	return pos
}

func (r *Replicator) Status() map[string]any {
	return map[string]any{
		"filename": r.CurrentFilename(),
		"position": r.CurrentPosition(),
		"server":   fmt.Sprintf("%s:%d", r.cfg.Host, r.cfg.Port),
	}
}

// queryMasterStatus 直连上游 MySQL，查询当前最新 binlog 文件与位置。
func queryMasterStatus(cfg ReplicatorConfig) (file string, pos uint32, err error) {
	// 使用 DSN 不指定库名，避免库不存在导致失败
	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/?timeout=5s&readTimeout=5s&writeTimeout=5s&charset=utf8mb4,utf8",
		cfg.User, cfg.Password, cfg.Host, cfg.Port)
	db, e := sql.Open("mysql", dsn)
	if e != nil {
		return "", 0, e
	}
	defer db.Close()
	row := db.QueryRow("SHOW MASTER STATUS")
	var binlogDoDB, binlogIgnoreDB, executedGtidSet sql.NullString
	var f string
	var p uint32
	// SHOW MASTER STATUS 返回列: File, Position, Binlog_Do_DB, Binlog_Ignore_DB, Executed_Gtid_Set
	if e = row.Scan(&f, &p, &binlogDoDB, &binlogIgnoreDB, &executedGtidSet); e != nil {
		return "", 0, e
	}
	return f, p, nil
}
