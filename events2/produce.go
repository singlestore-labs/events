// Package events2 implements the abstract types using SingleStore
package events2

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"time"

	sq "github.com/Masterminds/squirrel"
	_ "github.com/go-sql-driver/mysql"
	"github.com/memsql/errors"
	"github.com/muir/libschema"
	"github.com/muir/libschema/lssinglestore"
	"github.com/singlestore-labs/codegate"

	"github.com/singlestore-labs/events"
	"github.com/singlestore-labs/events/eventdb"
	"github.com/singlestore-labs/events/eventmodels"
	"github.com/singlestore-labs/events/internal"
	"github.com/singlestore-labs/generic"
)

const (
	produceFromTableBuffer = 512
	minimumLockAttemptTime = 100 * time.Millisecond // DB BEGIN + SELECT FOR UPDATE
	foreverLockAttemptTime = time.Minute * 2
	// trimOffset is extra time TrimEventsProcessed keeps records. processedAt is a DATETIME
	// without a time zone, so this covers the widest time zone gap (UTC+14 to UTC-12).
	trimOffset = 26 * time.Hour

	// fastPathSendTimeout bounds one post-commit send. It matches the kafka
	// writer's default write timeout. sendAfterGrace is the same length and is
	// stamped at the end of the user transaction, so it covers that send and
	// not the transaction that wrote the row.
	//
	// sendAfterRollbackMargin is reserved before sendAfter so a cancelled send
	// can roll back before catch-up locks the same rows.
	fastPathSendTimeout     = 10 * time.Second
	sendAfterGrace          = fastPathSendTimeout
	sendAfterRollbackMargin = time.Second
)

var debugging = os.Getenv("EVENTS_DEBUG_PRODUCE") == "true"

// TODO: remove this code gate once SingleStore catch-up lock separation is stable in production.
// Disabling it restores the previous catch-up scan and post-commit send.
var gateEventsCatchUpLockSeparation = codegate.New("EventsCatchUpLockSeparation")

type Connection[TX eventdb.BasicTX, DB eventdb.BasicDB[TX]] struct {
	eventdb.BasicDB[TX]
	lockPrefix string
	producer   eventmodels.Producer[eventmodels.BinaryEventID, TX]
	// catchUpBuckets is how many id ranges one catch-up pass walks.
	// catchUpStride and catchUpOffset are chosen in New and then left alone.
	// The count may be changed with SetCatchUpBuckets before catch-up starts.
	// These are plain ints: nothing changes them once catch-up is running, and
	// they are not goroutine-safe.
	catchUpBuckets int
	catchUpStride  int
	catchUpOffset  int
}

func New[TX eventdb.BasicTX, DB eventdb.BasicDB[TX]](db DB, lockPrefix string) *Connection[TX, DB] {
	// math/rand's global generator is auto-seeded as of Go 1.20.
	conn := &Connection[TX, DB]{
		BasicDB:        db,
		lockPrefix:     lockPrefix,
		catchUpBuckets: defaultCatchUpBuckets,
		catchUpStride:  primesAtLeast100[rand.Intn(len(primesAtLeast100))],
		// Reduced modulo the bucket count. The draw goes up to the largest
		// stride prime so a larger count, set later, can still start anywhere.
		catchUpOffset: rand.Intn(primesAtLeast100[len(primesAtLeast100)-1]),
	}
	return conn
}

func Migrations(database *libschema.Database, singlestore *lssinglestore.SingleStore) {
	database.Migrations("events",
		lssinglestore.Script("create-locks-table", `
			CREATE TABLE IF NOT EXISTS eventLocks (
				lockName	VARCHAR(255)			NOT NULL,
				fluf		int,
				PRIMARY KEY (lockName),
				SHARD KEY (lockName)
			)
			COMMENT 'used for SELECT FOR UPDATE, no data ever written'`),

		lssinglestore.Script("create-eventsOutgoing-table", `
			CREATE TABLE IF NOT EXISTS eventsOutgoing (
				id		BINARY(16)			NOT NULL,
				topic		varchar(255)			NOT NULL,
				ts		datetime(6)			NOT NULL,
				sequenceNumber	int				NOT NULL,
				`+"`key`"+`	text				NOT NULL,
				headers		json				NOT NULL,
				data		json				NOT NULL,
				sendAfter	datetime(6)			NOT NULL DEFAULT NOW(6),
				PRIMARY KEY (id),
				SORT KEY (ts, sequenceNumber, id),
				SHARD KEY (id)
			)
			COMMENT 'ephemeral data, only existing until events are sent to Kafka'`),

		lssinglestore.Script("add-eventsOutgoing-sendAfter", `
			ALTER TABLE eventsOutgoing
			ADD COLUMN sendAfter DATETIME(6) NOT NULL DEFAULT NOW(6)`,
			libschema.SkipIf(func() (bool, error) {
				return singlestore.DoesColumnExist("eventsOutgoing", "sendAfter")
			}),
		),

		lssinglestore.Script("create-eventsOutgoing-ts-index", `
			CREATE INDEX eventsOutgoing_ts_idx ON eventsOutgoing (ts, sequenceNumber)`,
			libschema.SkipIf(func() (bool, error) {
				return singlestore.TableHasIndex("eventsOutgoing", "eventsOutgoing_ts_idx")
			}),
		),

		lssinglestore.Script("create-eventsProcessed-table", `
			CREATE TABLE IF NOT EXISTS eventsProcessed (
				topic		varchar(255)			NOT NULL,
				handlerName	varchar(255)			NOT NULL,
				source		varchar(255)			NOT NULL,
				id		varchar(255)			NOT NULL,
				processedAt	datetime(6),
				PRIMARY KEY	(topic, source, id, handlerName),
				SHARD KEY	(topic, source, id, handlerName)
			)
			COMMENT 'persistent data to track exactly-once consumer deliveries'`),

		lssinglestore.Script("create-eventsProcessed-topic-processedAt-index", `
			CREATE INDEX eventsProcessed_topic_processedAt_idx ON eventsProcessed (topic, processedAt)`,
			libschema.SkipIf(func() (bool, error) {
				return singlestore.TableHasIndex("eventsProcessed", "eventsProcessed_topic_processedAt_idx")
			}),
		),
	)
}

var _ eventmodels.AbstractDB[eventmodels.BinaryEventID, eventdb.BasicTX] = &Connection[eventdb.BasicTX, eventdb.BasicDB[eventdb.BasicTX]]{}

var _ eventmodels.CanAugment[eventmodels.BinaryEventID, eventdb.BasicTX] = &Connection[eventdb.BasicTX, eventdb.BasicDB[eventdb.BasicTX]]{}

func (c *Connection[TX, DB]) AugmentWithProducer(producer eventmodels.Producer[eventmodels.BinaryEventID, TX]) {
	c.producer = producer
	if augmenter, ok := any(c.BasicDB).(eventmodels.CanAugment[eventmodels.BinaryEventID, TX]); ok {
		augmenter.AugmentWithProducer(producer)
	}
}

// The methods that Connection supports are all done with stubs so that the underlying implementations can be
// reused by other implementations of AbstractDB.

// backupTracer only needs to create a tracer if we don't have a producer.
func (c Connection[TX, DB]) backupTracer() eventmodels.Tracer {
	if c.producer == nil {
		return log.Printf
	}
	return nil
}

func (c *Connection[TX, DB]) Transact(ctx context.Context, f func(TX) error) error {
	return eventdb.Transact[eventmodels.BinaryEventID, TX, *Connection[TX, DB]](ctx, c, c.backupTracer(), f, SaveEventsInsideTx[TX], c.producer)
}

func (c *Connection[TX, DB]) LockOrError(ctx context.Context, key uint32, timeout time.Duration) (unlock func() error, err error) {
	return LockOrError[TX, *Connection[TX, DB]](ctx, c, key, timeout, c.lockPrefix)
}

func (c *Connection[TX, DB]) ProduceSpecificTxEvents(ctx context.Context, ids []eventmodels.BinaryEventID) (int, error) {
	return ProduceSpecificTxEvents(ctx, c, ids, c.producer)
}

func (c *Connection[TX, DB]) ProduceDroppedTxEvents(ctx context.Context, batchSize int) (int, error) {
	if !gateEventsCatchUpLockSeparation.Enabled() {
		return produceDroppedTxEventsLegacy[TX, *Connection[TX, DB]](ctx, c, batchSize, c.producer)
	}
	return ProduceDroppedTxEvents[TX, *Connection[TX, DB]](ctx, c, batchSize, c.producer, c.catchUpBuckets, c.catchUpStride, c.catchUpOffset)
}

func (c Connection[TX, DB]) MarkEventProcessed(ctx context.Context, tx TX, topic string, source string, id string, handlerName string) error {
	return MarkEventProcessed[TX](ctx, tx, topic, source, id, handlerName)
}

// TrimEventsProcessed deletes eventsProcessed rows for topic whose processedAt is before
// trimOlderThan minus trimOffset, in batches of batchSize.
//
// SingleStore only supports microsecond precision for DATETIME(6) values. Any time precision
// finer than a microsecond is truncated, so trimOlderThan is truncated to microseconds before
// it is compared with processedAt.
func (c Connection[TX, DB]) TrimEventsProcessed(ctx context.Context, topic string, trimOlderThan time.Time, batchSize int, betweenBatchPause time.Duration) (int64, error) {
	if batchSize <= 0 {
		return 0, errors.Errorf("trim batch size %d must be positive", batchSize)
	}
	if betweenBatchPause < 0 {
		return 0, errors.Errorf("between batch pause %s must not be negative", betweenBatchPause)
	}
	// processedAt is written by NOW() in the cluster's time zone. SingleStore only supports
	// microsecond precision, so finer precision is truncated.
	trimOlderThan = trimOlderThan.Add(-trimOffset).Truncate(time.Microsecond)
	var total int64
	for {
		result, err := c.ExecContext(ctx, `
			DELETE FROM eventsProcessed
			WHERE topic = ? AND processedAt < ?
			LIMIT ?`,
			topic, trimOlderThan, batchSize)
		if err != nil {
			return total, errors.Errorf("could not trim processed events for topic (%s): %w", topic, err)
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return total, errors.Errorf("could not trim processed events for topic (%s): %w", topic, err)
		}
		total += rows
		if rows < int64(batchSize) {
			return total, nil
		}
		if err := internal.Sleep(ctx, betweenBatchPause); err != nil {
			return total, err
		}
	}
}

func (c Connection[TX, DB]) SaveEventsInsideTx(ctx context.Context, tx TX, events ...eventmodels.ProducingEvent) (map[string][]eventmodels.BinaryEventID, error) {
	return SaveEventsInsideTx[TX](ctx, c.backupTracer(), tx, c.producer, events...)
}

func LockOrError[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](
	ctx context.Context, db DB, key uint32, timeout time.Duration, lockPrefix string,
) (unlock func() error, err error) {
	done := make(chan struct{})
	lockString := fmt.Sprintf("%s-%d", lockPrefix, key)
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		if err != nil {
			cancel()
			close(done)
			//nolint:unparam
			unlock = func() error { return nil }
		} else {
			//nolint:unparam
			unlock = func() error {
				close(done)
				cancel()
				return nil
			}
		}
	}()
	if timeout == 0 {
		timeout = foreverLockAttemptTime
	}
	if timeout < minimumLockAttemptTime {
		timeout = minimumLockAttemptTime
	}
	ereturn := make(chan error)
	_, err = db.ExecContext(ctx, `
		INSERT IGNORE eventLocks (lockName, fluf)
		VALUES	(?, 0)`, lockString)
	if err != nil {
		return
	}
	go func() {
		_ = db.Transact(ctx, func(tx TX) error {
			var ignored string
			err = tx.QueryRowContext(ctx, `
				SELECT	lockName
				FROM	eventLocks
				WHERE	lockName = ?
				FOR UPDATE`, lockString).Scan(&ignored)
			if err != nil {
				ereturn <- err
				return err
			}
			ereturn <- nil
			<-done
			return sql.ErrNoRows // any error will trigger a rollback
		})
	}()
	timer := time.NewTimer(timeout)
	select {
	case err = <-ereturn:
		timer.Stop()
		if err != nil {
			err = errors.Wrapf(err, "obtain lock on %s", lockString)
			return
		}
		return
	case <-timer.C:
		cancel()
		err = eventmodels.TimeoutErr.Errorf("could not obtain lock on %s in %s", lockString, timeout)
		return
	}
}

func ProduceSpecificTxEvents[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, ids []eventmodels.BinaryEventID, producer eventmodels.Producer[eventmodels.BinaryEventID, TX]) (int, error) {
	if !gateEventsCatchUpLockSeparation.Enabled() {
		return produceSpecificTxEventsLegacy[TX, DB](ctx, db, ids, producer)
	}
	// One attempt. The rows are sent now. sendAfter is the deadline for
	// releasing their locks, not a time to wait for. The limit is
	// fastPathSendTimeout, shortened so the locks are released
	// sendAfterRollbackMargin before the earliest row's sendAfter. That
	// deadline is read from the database clock. A shorter caller deadline
	// still wins. A small remainder still starts the attempt; the margin is
	// what lets a cancellation roll back before catch-up. When this server
	// is polling and the deadline has already passed, the rows are left for
	// catch-up.
	timeout := fastPathSendTimeout
	if producer != nil && len(ids) > 0 {
		// remaining is measured when the database evaluates NOW(6). The
		// reply takes time to come back, so that time comes out of the budget.
		queryStart := time.Now()
		remaining, ok, err := sendAfterRemaining(ctx, db, ids)
		if err != nil {
			if ctx.Err() != nil {
				return 0, nil
			}
			return 0, err
		}
		if ok {
			budget := remaining - sendAfterRollbackMargin - time.Since(queryStart)
			switch {
			case budget <= 0 && producer.CatchUpProduceRunning():
				return 0, nil
			case budget > 0 && budget < timeout:
				timeout = budget
			}
		}
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	startTime := time.Now()
	count, err := produceEvents[TX, DB](ctx, db, eventmodels.ProduceInTransaction, ids, producer)
	events.ObserveProduceLatency(err, startTime)
	if errors.Is(err, sql.ErrNoRows) {
		return count, nil
	}
	return count, err
}

// ProduceDroppedTxEvents drains one catch-up pass. It is not safe to change
// the number of buckets while a call is running, or to call it in parallel
// with itself.
func ProduceDroppedTxEvents[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, batchSize int, producer eventmodels.Producer[eventmodels.BinaryEventID, TX], bucketCount, stride, offset int) (int, error) {
	if producer == nil {
		return 0, errors.Errorf("attempt to produce dropped events with a connection not augmented with a producer")
	}
	var totalCount int
	var counts []int
	if bucketCount > 1 {
		var err error
		counts, err = selectCatchUpBucketCounts(ctx, db, bucketCount)
		if err != nil {
			if ctx.Err() != nil {
				return totalCount, nil
			}
			_ = producer.RecordError(ctx, "produceStoredEvents", err)
			return totalCount, err
		}
	}
	active := make([]bool, bucketCount)
	for bucket := 0; bucket < bucketCount; bucket++ {
		if counts == nil || counts[bucket] > 0 {
			active[bucket] = true
		}
	}
	// One batch per bucket before any bucket gets another, so a full bucket
	// cannot take the whole pass. A short or empty batch is finished.
	more := true
	for more {
		more = false
		for step := 0; step < bucketCount; step++ {
			if ctx.Err() != nil {
				return totalCount, nil
			}
			// Each pod starts at a random bucket and then walks in its own order,
			// so catch-up passes do not all lock the same id range. SingleStore
			// has no SKIP LOCKED.
			bucket := bucketForStep(step, stride, offset, bucketCount)
			if !active[bucket] {
				continue
			}
			ids, err := selectCatchUpIDs(ctx, db, batchSize, bucket, bucketCount)
			if err != nil {
				if ctx.Err() != nil {
					return totalCount, nil
				}
				_ = producer.RecordError(ctx, "produceStoredEvents", err)
				return totalCount, err
			}
			if len(ids) == 0 {
				active[bucket] = false
				continue
			}
			count, err := produceEvents(ctx, db, eventmodels.ProduceCatchUp, ids, producer)
			totalCount += count
			if ctx.Err() != nil {
				return totalCount, nil
			}
			switch {
			case errors.Is(err, sql.ErrNoRows):
				// The pre-selected rows were taken by another producer.
				more = true
			case err != nil:
				_ = producer.RecordError(ctx, "produceStoredEvents", err)
				return totalCount, err
			default:
				producer.TracerProvider(ctx)("[events] Catch-up background producer sent %d events", count)
				if len(ids) < batchSize {
					active[bucket] = false
				} else {
					more = true
				}
			}
		}
	}
	if totalCount == 0 && debugging {
		producer.TracerProvider(ctx)("[events] Catch-up background producer found no pending events")
	}
	return totalCount, nil
}

// produceEvents locks the given outgoing rows, deletes them, and sends them to
// the message queue. Locks are taken by primary key. If none of the ids are
// still pending, sql.ErrNoRows is returned.
//
// While this server is polling for dropped events, a post-commit send leaves
// rows whose sendAfter has passed. Those belong to catch-up. Otherwise every
// requested id is sent so nothing is stranded.
func produceEvents[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, method eventmodels.ProduceMethod, ids []eventmodels.BinaryEventID, producer eventmodels.Producer[eventmodels.BinaryEventID, TX]) (int, error) {
	if producer == nil {
		return 0, errors.Errorf("attempt to produce events with a connection not augmented with a producer")
	}
	select {
	case <-ctx.Done():
		// They'll have to be sent some other way since this context is closed
		// The CatchUpProducer from some process that isn't shut down will likely pick up these events
		return 0, nil // on purpose
	default:
	}
	if len(ids) == 0 {
		return 0, sql.ErrNoRows
	}

	sb := sq.
		Select("id", "topic", "ts", "sequenceNumber", "`key`", "data", "headers").
		From("eventsOutgoing").
		Where(sq.Eq{"id": ids}).
		Suffix("FOR UPDATE").
		PlaceholderFormat(sq.Question)
	if method == eventmodels.ProduceInTransaction && producer.CatchUpProduceRunning() {
		sb = sb.Where("sendAfter > NOW(6)")
	}
	q, args, err := sb.ToSql()
	if err != nil {
		return 0, errors.Errorf("[Events] cannot build query to produce events: %w", err)
	}
	order := make(map[string]int, len(ids))
	for i, id := range ids {
		order[id.String()] = i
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
		if err := rows.Err(); err != nil {
			return errors.Errorf("cannot read list of events to produce: %w", err)
		}
		if len(toProduce) == 0 {
			return sql.ErrNoRows
		}
		sort.SliceStable(toProduce, func(i, j int) bool {
			return order[toProduce[i].ID.String()] < order[toProduce[j].ID.String()]
		})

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

func sendAfterExpr(catchUpRunning bool) sq.Sqlizer {
	if !catchUpRunning {
		return sq.Expr("NOW(6)")
	}
	return sq.Expr(fmt.Sprintf("NOW(6) + INTERVAL %d MICROSECOND", sendAfterGrace.Microseconds()))
}

// selectCatchUpIDs reads ids of rows catch-up is allowed to send, without
// locking them. The caller then locks those ids by primary key. A bucket count
// of 1 covers the whole id space.
func selectCatchUpIDs[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, limit, bucket, bucketCount int) (ids []eventmodels.BinaryEventID, err error) {
	sb := sq.Select("id").
		From("eventsOutgoing").
		Where("sendAfter <= NOW(6)").
		OrderBy("ts ASC", "sequenceNumber ASC").
		Limit(uint64(limit)).
		PlaceholderFormat(sq.Question)
	sb = applyBucketBounds(sb, bucket, bucketCount)
	q, args, err := sb.ToSql()
	if err != nil {
		return nil, errors.Errorf("[Events] cannot build catch-up id query: %w", err)
	}
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, errors.Errorf("cannot list events for catch-up: %w", err)
	}
	defer func() {
		closeErr := rows.Close()
		if err == nil && closeErr != nil {
			err = errors.Errorf("cannot close catch-up id cursor: %w", closeErr)
		}
	}()
	for rows.Next() {
		var id eventmodels.BinaryEventID
		if err = rows.Scan(&id); err != nil {
			return nil, errors.Errorf("cannot scan catch-up event id: %w", err)
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		return nil, errors.Errorf("cannot read catch-up event ids: %w", err)
	}
	return ids, nil
}

// sendAfterRemaining is how long the database clock says remains until the
// earliest sendAfter among these ids. ok is false when none of the ids are
// still in the table.
func sendAfterRemaining[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, ids []eventmodels.BinaryEventID) (remaining time.Duration, ok bool, err error) {
	q, args, err := sq.Select("TIMESTAMPDIFF(MICROSECOND, NOW(6), MIN(sendAfter))").
		From("eventsOutgoing").
		Where(sq.Eq{"id": ids}).
		PlaceholderFormat(sq.Question).
		ToSql()
	if err != nil {
		return 0, false, errors.Errorf("cannot build sendAfter deadline query: %w", err)
	}
	var micros sql.NullInt64
	if err := db.QueryRowContext(ctx, q, args...).Scan(&micros); err != nil {
		return 0, false, errors.Errorf("cannot read sendAfter deadline: %w", err)
	}
	if !micros.Valid {
		return 0, false, nil
	}
	return time.Duration(micros.Int64) * time.Microsecond, true, nil
}

// selectCatchUpBucketCounts returns how many catch-up-eligible rows are in
// each bucket. The result is one JSON array so a changing bucket count still
// scans into one Go value.
func selectCatchUpBucketCounts[TX eventmodels.AbstractTX, DB eventmodels.CanTransact[TX]](ctx context.Context, db DB, bucketCount int) ([]int, error) {
	q, args := catchUpBucketCountSQL(bucketCount)
	var raw []byte
	if err := db.QueryRowContext(ctx, q, args...).Scan(&raw); err != nil {
		return nil, errors.Errorf("cannot count catch-up events by bucket: %w", err)
	}
	counts := make([]int, 0, bucketCount)
	if err := json.Unmarshal(raw, &counts); err != nil {
		return nil, errors.Errorf("cannot read catch-up bucket counts: %w", err)
	}
	if len(counts) != bucketCount {
		return nil, errors.Errorf("catch-up bucket count query returned %d counts for %d buckets", len(counts), bucketCount)
	}
	return counts, nil
}

func MarkEventProcessed[TX eventmodels.AbstractTX](ctx context.Context, tx TX, topic string, source string, id string, handlerName string) error {
	result, err := tx.ExecContext(ctx, `
		INSERT IGNORE INTO eventsProcessed (topic, source, id, handlerName, processedAt)
		VALUES (?, ?, ?, ?, now())`,
		topic, source, id, handlerName)
	if err != nil {
		return errors.Errorf("consume could not mark event as delivered: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return errors.Errorf("consume could not mark event as delivered: %w", err)
	}
	if rowsAffected == 0 {
		return eventmodels.ErrAlreadyProcessed.Errorf("event (%s %s %s) is already delivered to handler (%s)", topic, source, id, handlerName)
	}
	return nil
}

// SaveEventsInsideTx is meant to be used inside a transaction to persist
// events as part of that transaction. backupTracer is unused if producer is provided.
// topics are unvalidated if a producer is not provided.
func SaveEventsInsideTx[TX eventmodels.AbstractTX](ctx context.Context, backupTracer eventmodels.Tracer, tx TX, optProducer eventmodels.Producer[eventmodels.BinaryEventID, TX], events ...eventmodels.ProducingEvent) (map[string][]eventmodels.BinaryEventID, error) {
	if !gateEventsCatchUpLockSeparation.Enabled() {
		return saveEventsInsideTxLegacy[TX](ctx, backupTracer, tx, optProducer, events...)
	}
	if len(events) == 0 {
		return nil, nil
	}
	err := eventdb.ValidateEventTopics(ctx, optProducer, events...)
	if err != nil {
		return nil, err
	}
	ids := eventdb.PreAllocateIDMap[eventmodels.BinaryEventID](events...)
	ib := sq.Insert("eventsOutgoing").
		Columns("id", "sequenceNumber", "topic", "ts", "`key`", "data", "headers", "sendAfter").
		PlaceholderFormat(sq.Question)
	// Insert with sendAfter = NOW(6). When a producer is configured, the last
	// statement stamps NOW(6) plus the grace so any server's catch-up waits
	// out the post-commit send. Transact makes this call after the user's
	// function returns, immediately before commit. With no producer, only
	// catch-up can send the row, so it stays eligible immediately.
	stampGrace := optProducer != nil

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
		ib = ib.Values(id, i+1, event.GetTopic(), event.GetTimestamp().UTC().Format("2006-01-02 15:04:05.000000"), event.GetKey(), enc, headersEnc, sq.Expr("NOW(6)"))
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
	if stampGrace {
		if err := stampSendAfter(ctx, tx, ids); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

func stampSendAfter[TX eventmodels.AbstractTX](ctx context.Context, tx TX, ids map[string][]eventmodels.BinaryEventID) error {
	flat := make([]eventmodels.BinaryEventID, 0)
	for _, topicIDs := range ids {
		flat = append(flat, topicIDs...)
	}
	q, args, err := sq.Update("eventsOutgoing").
		Set("sendAfter", sendAfterExpr(true)).
		Where(sq.Eq{"id": flat}).
		PlaceholderFormat(sq.Question).
		ToSql()
	if err != nil {
		return errors.Errorf("cannot build sendAfter update: %w", err)
	}
	_, err = tx.ExecContext(ctx, q, args...)
	if err != nil {
		return errors.Errorf("cannot stamp sendAfter: %w", err)
	}
	return nil
}
