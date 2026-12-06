package api

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"pitwall/internal/config"
	"pitwall/internal/twin"
)

// Feed keeps a Store up to date from Kafka.
type Feed struct {
	store  *Store
	client *kgo.Client
	admin  *kadm.Client

	twinsTopic, alertsTopic, telemetryTopic, group string
}

// NewFeed prepares a reader for the twins and alerts topics.
//
// It deliberately has no consumer group. A group would remember where it
// stopped; the API wants the opposite: read everything from the start on
// every boot, so its memory always matches what Kafka holds.
func NewFeed(store *Store, brokers []string, ns string) (*Feed, error) {
	f := &Feed{
		store:          store,
		twinsTopic:     config.TwinsTopic(ns),
		alertsTopic:    config.AlertsTopic(ns),
		telemetryTopic: config.TelemetryTopic(ns),
		group:          config.ProcessorGroup(ns),
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(f.twinsTopic, f.alertsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// The processor writes twins and alerts inside Kafka transactions.
		// "Read committed" means: only show me records whose transaction
		// committed. Records from a cancelled transaction never appear.
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	if err != nil {
		return nil, err
	}
	f.client = client
	f.admin = kadm.NewClient(client)
	return f, nil
}

func (f *Feed) Close() { f.client.Close() }

// Run reads records until ctx ends. Each twin record replaces that car's
// entry in the store; each alert record is added to the alert list.
func (f *Feed) Run(ctx context.Context) {
	go f.watchGroup(ctx)
	for ctx.Err() == nil {
		fetches := f.client.PollFetches(ctx)
		fetches.EachError(func(topic string, partition int32, err error) {
			if ctx.Err() == nil {
				log.Printf("kafka: %s[%d]: %v", topic, partition, err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			switch r.Topic {
			case f.twinsTopic:
				var t twin.Twin
				if json.Unmarshal(r.Value, &t) == nil && t.VIN != "" {
					f.store.PutTwin(t)
				}
			case f.alertsTopic:
				var a twin.Alert
				if json.Unmarshal(r.Value, &a) == nil && a.ID != "" {
					f.store.AddAlert(a)
				}
			}
		})
	}
}

// watchGroup asks Kafka once a second how the processors are doing.
func (f *Feed) watchGroup(ctx context.Context) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			f.store.Tick()
			reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			lag, members, err := f.groupState(reqCtx)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("kafka: reading group state: %v", err)
				}
				continue
			}
			f.store.SetGroup(lag, members)
		}
	}
}

// groupState works out the processors' lag and how many are alive.
//
// Lag for one partition = the offset of the newest telemetry message, minus
// the offset the processors have committed. If they have never committed for
// a partition, everything in it still counts as unprocessed.
func (f *Feed) groupState(ctx context.Context) (lag int64, members int, err error) {
	ends, err := f.admin.ListEndOffsets(ctx, f.telemetryTopic)
	if err != nil {
		return 0, 0, err
	}
	starts, err := f.admin.ListStartOffsets(ctx, f.telemetryTopic)
	if err != nil {
		return 0, 0, err
	}
	committed, err := f.admin.FetchOffsets(ctx, f.group)
	if err != nil {
		return 0, 0, err
	}

	ends.Each(func(end kadm.ListedOffset) {
		if end.Err != nil || end.Partition < 0 {
			return
		}
		from := int64(0)
		if c, ok := committed.Lookup(end.Topic, end.Partition); ok && c.Err == nil && c.At >= 0 {
			from = c.At
		} else if s, ok := starts.Lookup(end.Topic, end.Partition); ok && s.Err == nil {
			from = s.Offset
		}
		if end.Offset > from {
			lag += end.Offset - from
		}
	})

	groups, err := f.admin.DescribeGroups(ctx, f.group)
	if err != nil {
		return lag, 0, err
	}
	if g, ok := groups[f.group]; ok {
		members = len(g.Members)
	}
	return lag, members, nil
}
