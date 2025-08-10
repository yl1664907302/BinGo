package binlog

import (
	"context"
	"log/slog"
)

// Service 最小封装：仅将 Replicator 的事件推给已注册的 sinks。
type Service struct {
	replicator *Replicator
	sinks      []Sink
}

func NewService(repCfg ReplicatorConfig) *Service {
	s := &Service{}
	s.replicator = NewReplicator(repCfg, func(evt Event) {
		for _, sink := range s.sinks {
			if err := sink.Consume(evt); err != nil {
				slog.Error("sink consume error", slog.Any("error", err))
			}
		}
	})
	return s
}

func (s *Service) Start(ctx context.Context) {
	go func() {
		if err := s.replicator.Start(ctx); err != nil {
			slog.Error("replicator stopped", slog.Any("error", err))
		}
	}()
}

// Sink represents a downstream consumer (e.g., another MySQL).
type Sink interface{ Consume(Event) error }

// AddSink registers a sink.
func (s *Service) AddSink(sk Sink) { s.sinks = append(s.sinks, sk) }
