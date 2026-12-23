package events2

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/memsql/errors"

	"github.com/singlestore-labs/events"
	"github.com/singlestore-labs/events/eventdb"
	"github.com/singlestore-labs/events/eventmodels"
	"github.com/singlestore-labs/generic"
)

// The functions in this file are the catch-up scan, post-commit send, and
// in-transaction save from before gateEventsCatchUpLockSeparation. Delete
// this file when that gate is removed.

func produceSpecificTxEventsLegacy[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, ids []eventmodels.BinaryEventID, producer eventmodels.Producer[eventmodels.BinaryEventID, TX]) (int, error) {
	startTime := time.Now()
	count, err := produceEventsLegacy[TX, DB](ctx, db, eventmodels.ProduceInTransaction, 0, ids, producer)
	events.ObserveProduceLatency(err, startTime)
	if errors.Is(err, sql.ErrNoRows) {
		return count, nil
	}
	return count, err
}

func produceDroppedTxEventsLegacy[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, batchSize int, producer eventmodels.Producer[eventmodels.BinaryEventID, TX]) (int, error) {
	if producer == nil {
		return 0, errors.Errorf("attempt to produce dropped events with a connection not augmented with a producer")
	}
	var totalCount int
	for {
		count, err := produceEventsLegacy(ctx, db, eventmodels.ProduceCatchUp, batchSize, nil, producer)
		totalCount += count
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if debugging {
				producer.TracerProvider(ctx)("[events] Catch-up background producer found no pending events")
			}
			return totalCount, nil
		case err != nil:
			_ = producer.RecordError(ctx, "produceStoredEvents", err)
			return totalCount, err
		default:
			producer.TracerProvider(ctx)("[events] Catch-up background producer sent %d events", count)
			if count == 0 {
				return totalCount, nil
			}
		}
	}
}

// produceEventsLegacy locks outgoing rows with FOR UPDATE and sends them.
// With no ids, it locks by ORDER BY ts, sequenceNumber LIMIT. With ids, it
// locks those rows and ignores the limit.
func produceEventsLegacy[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, method eventmodels.ProduceMethod, limit int, ids []eventmodels.BinaryEventID, producer eventmodels.Producer[eventmodels.BinaryEventID, TX]) (int, error) {
	if producer == nil {
		return 0, errors.Errorf("attempt to produce events with a connection not augmented with a producer")
	}
	select {
	case <-ctx.Done():
		return 0, nil
	default:
	}

	sb := sq.
		Select("id", "topic", "ts", "sequenceNumber", "`key`", "data", "headers").
		From("eventsOutgoing").
		Suffix("FOR UPDATE").
		PlaceholderFormat(sq.Question)

	if len(ids) == 0 {
		sb = sb.Limit(uint64(limit)).
			OrderBy("ts ASC", "sequenceNumber ASC")
	} else {
		sb = sb.Where(sq.Eq{"id": ids})
	}
	q, args, err := sb.PlaceholderFormat(sq.Question).ToSql()
	if err != nil {
		return 0, errors.Errorf("[Events] cannot build query to produce events: %w", err)
	}
	var count int
	err = db.Transact(ctx, func(tx TX) (finalErr error) {
		rows, err := tx.QueryContext(ctx, q, args...)
		if err != nil {
			return errors.WithStack(err)
		}
		defer func() {
			err := rows.Close()
			if finalErr == nil && err != nil {
				finalErr = errors.Errorf("cannot close delete events produce cursor: %w", err)
			}
		}()
		var toProduce []*eventdb.ProducingEventBlob[eventmodels.BinaryEventID]
		for rows.Next() {
			var blob eventdb.ProducingEventBlob[eventmodels.BinaryEventID]
			err := rows.Scan(&blob.ID, &blob.KafkaTopic, &blob.TS, &blob.SequenceNumber, &blob.K, &blob.Data, &blob.EncodedHeader)
			if err != nil {
				return errors.Errorf("cannot scan list of events to produce: %w", err)
			}
			err = json.Unmarshal(blob.EncodedHeader, &blob.HeaderMap)
			if err != nil {
				return errors.Errorf("produce cannot unmarshal event header map: %w", err)
			}
			if _, ok := blob.HeaderMap["id"]; !ok {
				blob.HeaderMap["id"] = []string{blob.ID.String()}
			}
			toProduce = append(toProduce, &blob)
		}

		if len(toProduce) == 0 {
			return sql.ErrNoRows
		}

		deleteIDs := generic.TransformSlice(toProduce,
			func(blob *eventdb.ProducingEventBlob[eventmodels.BinaryEventID]) eventmodels.BinaryEventID {
				return blob.ID
			})
		deleteQuery, deleteArgs, err := sq.
			Delete("eventsOutgoing").
			Where(sq.Eq{"id": deleteIDs}).
			PlaceholderFormat(sq.Question).
			ToSql()
		if err != nil {
			return errors.WithStack(err)
		}
		results, err := tx.ExecContext(ctx, deleteQuery, deleteArgs...)
		if err != nil {
			return errors.WithStack(err)
		}
		rowCount, err := results.RowsAffected()
		if err != nil {
			return errors.WithStack(err)
		}
		if rowCount != int64(len(toProduce)) {
			return errors.Errorf("attempt to delete events (%d) from outgoing table didn't work (%d)", len(toProduce), rowCount)
		}

		count += len(toProduce)
		err = producer.Produce(ctx, method, generic.TransformSlice(toProduce,
			func(blob *eventdb.ProducingEventBlob[eventmodels.BinaryEventID]) eventmodels.ProducingEvent {
				return eventmodels.ProducingEvent(blob)
			})...)
		if err != nil {
			return err
		}
		return nil
	})
	return count, err
}

func saveEventsInsideTxLegacy[TX eventmodels.AbstractTX](ctx context.Context, backupTracer eventmodels.Tracer, tx TX, optProducer eventmodels.Producer[eventmodels.BinaryEventID, TX], events ...eventmodels.ProducingEvent) (map[string][]eventmodels.BinaryEventID, error) {
	if len(events) == 0 {
		return nil, nil
	}
	err := eventdb.ValidateEventTopics(ctx, optProducer, events...)
	if err != nil {
		return nil, err
	}
	ids := eventdb.PreAllocateIDMap[eventmodels.BinaryEventID](events...)
	ib := sq.Insert("eventsOutgoing").
		Columns("id", "sequenceNumber", "topic", "ts", "`key`", "data", "headers").
		PlaceholderFormat(sq.Question)

	for i, event := range events {
		topic := event.GetTopic()
		id := eventmodels.BinaryEventID{}.New()
		ids[topic] = append(ids[topic], id)
		headers := event.GetHeaders()
		enc, err := json.Marshal(event)
		if err != nil {
			return nil, errors.Errorf("could not encode event to produce in topic (%s): %w", event.GetTopic(), err)
		}
		headersEnc, err := json.Marshal(headers)
		if err != nil {
			return nil, errors.Errorf("could not encode event headers to produce in topic (%s): %w", event.GetTopic(), err)
		}
		ib = ib.Values(id, i+1, event.GetTopic(), event.GetTimestamp().UTC().Format("2006-01-02 15:04:05.000000"), event.GetKey(), enc, headersEnc)
	}
	tracer := backupTracer
	if optProducer != nil {
		tracer = optProducer.TracerProvider(ctx)
	}
	tracer("[events] saving %d events as part of a transaction, example topic: '%s'", len(events), events[0].GetTopic())
	sql, args, err := ib.PlaceholderFormat(sq.Question).ToSql()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	_, err = tx.ExecContext(ctx, sql, args...)
	if err != nil {
		tracer("[SaveEventsInsideTx] could not insert event: %s: %s", sql, err)
		return nil, errors.WithStack(err)
	}
	return ids, nil
}
