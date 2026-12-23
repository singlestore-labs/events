package events2_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/memsql/ntest"
	"github.com/stretchr/testify/require"

	"github.com/singlestore-labs/events/eventdb"
	"github.com/singlestore-labs/events/eventmodels"
	"github.com/singlestore-labs/events/events2"
)

// TestCatchUpBucketsParallel compares one catch-up bucket with eight when
// several pods drain eventsOutgoing at the same time. It stays skipped unless
// EVENTS_CATCHUP_CONTENTION=1, and it also needs EVENTS_S2TEST_DSN.
//
// Run it by itself. It deletes every row in eventsOutgoing and sets
// GLOBAL lock_wait_timeout for the duration of the test:
//
//	EVENTS_CATCHUP_CONTENTION=1 go test -count=1 -timeout 15m -run TestCatchUpBucketsParallel ./events2/
//
// The number that matters is time-to-send: how long an event waited after it
// became eligible before Produce was called for it. One bucket may still be
// sending when the per-trial limit hits; eight buckets is expected to finish
// and to send sooner.
func TestCatchUpBucketsParallel(t *testing.T) {
	if os.Getenv("EVENTS_CATCHUP_CONTENTION") == "" {
		t.Skip("set EVENTS_CATCHUP_CONTENTION=1 to compare catch-up bucket counts under parallel load")
	}

	ctx := context.Background()
	// Set the global before the pool opens. A session copies lock_wait_timeout
	// at connect time, so connections opened earlier would keep the old value.
	previous := setLockWaitTimeout(t, ctx, 1)
	t.Cleanup(func() {
		restoreLockWaitTimeout(t, previous)
	})

	db := sqlDB(ntest.BufferedLogger(t), ctx)
	db.SetMaxOpenConns(32)

	const (
		pods       = 8
		rows       = 50_000
		batchSize  = 64
		trialLimit = 4 * time.Minute
	)
	buckets := []int{1, 8}
	results := make([]contentionResult, len(buckets))
	for i, n := range buckets {
		results[i] = runCatchUpContention(t, ctx, db, n, pods, rows, batchSize, trialLimit)
		r := results[i]
		t.Logf("buckets=%d sent=%d leftover=%d lockWaits=%d otherErrors=%d timeToSend p50=%s p95=%s p99=%s max=%s",
			r.buckets, r.sent, r.leftover, r.lockWaits, r.otherErrors, r.p50, r.p95, r.p99, r.max)
	}

	one, eight := results[0], results[1]
	require.Zero(t, one.otherErrors, "buckets=1: %s", one.sample)
	require.Zero(t, eight.otherErrors, "buckets=8: %s", eight.sample)
	require.Equal(t, int64(rows), eight.sent, "buckets=8")
	require.Zero(t, eight.leftover, "buckets=8 left rows behind")
	require.Greater(t, one.sent, int64(0))
	require.Less(t, eight.p50, one.p50, "eight buckets should send the median event sooner")
}

type contentionResult struct {
	buckets     int
	sent        int64
	leftover    int
	lockWaits   int64
	otherErrors int64
	p50         time.Duration
	p95         time.Duration
	p99         time.Duration
	max         time.Duration
	sample      string
}

func runCatchUpContention(t *testing.T, ctx context.Context, db *sql.DB, buckets, pods, rows, batchSize int, limit time.Duration) contentionResult {
	t.Helper()
	_, err := db.ExecContext(ctx, "DELETE FROM eventsOutgoing")
	require.NoError(t, err)
	insertContentionRows(t, ctx, db, rows)

	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()

	// Rows are eligible now. Time-to-send is measured from here to the
	// Produce call for each event, which is when that event is sent.
	producer := &recordingProducer{ready: time.Now()}
	var lockWaits atomic.Int64
	var otherErrors atomic.Int64
	var sample atomic.Value
	var wg sync.WaitGroup
	for pod := 0; pod < pods; pod++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn := events2.New[*eventdb.ExampleBasicTX, eventdb.ExampleBasicDB](eventdb.ExampleBasicDB{DB: db}, "contention")
			conn.SetCatchUpBuckets(buckets)
			conn.AugmentWithProducer(producer)
			for ctx.Err() == nil {
				n, err := conn.ProduceDroppedTxEvents(ctx, batchSize)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					if isLockWait(err) {
						lockWaits.Add(1)
						continue
					}
					otherErrors.Add(1)
					sample.Store(err.Error())
					return
				}
				if n == 0 {
					return
				}
			}
		}()
	}
	wg.Wait()
	text, _ := sample.Load().(string)
	var leftover int
	require.NoError(t, db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM eventsOutgoing").Scan(&leftover))
	p50, p95, p99, max := producer.percentiles()
	return contentionResult{
		buckets:     buckets,
		sent:        int64(producer.sent()),
		leftover:    leftover,
		lockWaits:   lockWaits.Load(),
		otherErrors: otherErrors.Load(),
		p50:         p50,
		p95:         p95,
		p99:         p99,
		max:         max,
		sample:      text,
	}
}

func insertContentionRows(t *testing.T, ctx context.Context, db *sql.DB, rows int) {
	t.Helper()
	const chunk = 400
	rng := rand.New(rand.NewSource(1))
	for start := 0; start < rows; start += chunk {
		n := chunk
		if start+n > rows {
			n = rows - start
		}
		var b strings.Builder
		b.WriteString("INSERT INTO eventsOutgoing (id, topic, ts, sequenceNumber, `key`, headers, data, sendAfter) VALUES ")
		args := make([]any, 0, n*2)
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString("(?, 'contention', NOW(6), ?, 'k', '{}', '{}', NOW(6) - INTERVAL 1 SECOND)")
			id := make([]byte, 16)
			_, _ = rng.Read(id)
			args = append(args, id, start+i)
		}
		_, err := db.ExecContext(ctx, b.String(), args...)
		require.NoError(t, err)
	}
}

func setLockWaitTimeout(t *testing.T, ctx context.Context, seconds int) int {
	t.Helper()
	dsn := os.Getenv("EVENTS_S2TEST_DSN")
	require.NotEmpty(t, dsn)
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	var previous int
	err = db.QueryRowContext(ctx, "SELECT @@GLOBAL.lock_wait_timeout").Scan(&previous)
	if err == nil {
		_, err = db.ExecContext(ctx, fmt.Sprintf("SET GLOBAL lock_wait_timeout = %d", seconds))
	}
	closeErr := db.Close()
	require.NoError(t, err)
	require.NoError(t, closeErr)
	return previous
}

func restoreLockWaitTimeout(t *testing.T, seconds int) {
	t.Helper()
	dsn := os.Getenv("EVENTS_S2TEST_DSN")
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	_, err = db.ExecContext(context.Background(), fmt.Sprintf("SET GLOBAL lock_wait_timeout = %d", seconds))
	closeErr := db.Close()
	require.NoError(t, err)
	require.NoError(t, closeErr)
}

func isLockWait(err error) bool {
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1205 {
		return true
	}
	return strings.Contains(err.Error(), "Lock wait timeout")
}

// recordingProducer stamps time-to-send when Produce is called. That is the
// send, not the moment the flush loop returns.
type recordingProducer struct {
	ready time.Time
	mu    sync.Mutex
	waits []time.Duration
}

func (p *recordingProducer) sent() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.waits)
}

func (p *recordingProducer) percentiles() (p50, p95, p99, max time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.waits) == 0 {
		return 0, 0, 0, 0
	}
	sorted := append([]time.Duration(nil), p.waits...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	at := func(q float64) time.Duration {
		i := int(float64(len(sorted)-1) * q)
		return sorted[i]
	}
	return at(0.50), at(0.95), at(0.99), sorted[len(sorted)-1]
}

func (p *recordingProducer) DB() eventmodels.AbstractDB[eventmodels.BinaryEventID, *eventdb.ExampleBasicTX] {
	return nil
}

func (p *recordingProducer) Produce(_ context.Context, _ eventmodels.ProduceMethod, ev ...eventmodels.ProducingEvent) error {
	if len(ev) == 0 {
		return nil
	}
	waited := time.Since(p.ready)
	p.mu.Lock()
	for range ev {
		p.waits = append(p.waits, waited)
	}
	p.mu.Unlock()
	return nil
}

func (p *recordingProducer) ProduceFromTable(context.Context, map[string][]eventmodels.BinaryEventID) error {
	return nil
}

func (p *recordingProducer) RecordError(context.Context, string, error) error { return nil }

func (p *recordingProducer) RecordErrorNoWait(context.Context, string, error) error { return nil }

func (p *recordingProducer) IsConfigured() bool { return true }

func (p *recordingProducer) ValidateTopics(context.Context, []string) error { return nil }

func (p *recordingProducer) TracerProvider(context.Context) eventmodels.Tracer {
	return func(string, ...any) {}
}

func (p *recordingProducer) CatchUpProduceRunning() bool { return true }
