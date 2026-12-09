package eventtest

import (
	"context"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/memsql/errors"
	"github.com/memsql/ntest"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/singlestore-labs/events"
	"github.com/singlestore-labs/events/eventmodels"
)

// BackdateProcessed sets processedAt on the eventsProcessed row for topic and id.
// It only changes the database-side timestamp so tests can create old rows without waiting.
// Each database test package supplies its own implementation because the SQL dialect differs.
type BackdateProcessed func(ctx context.Context, topic, id string, processedAt time.Time) error

const trimTestSource = "trim-test"

type processedRow struct {
	topic, handler, id string
	processedAt        time.Time
	wantKept           bool
}

// TrimEventsProcessedTest verifies the eventsProcessed migrations and the TrimEventsProcessed query:
// only rows of the topic older than trimOlderThan minus the database's trim offset are deleted,
// deletes run in batches, and invalid arguments are rejected.
// Only the database is involved: rows are backdated in the database with backdate, and no
// Kafka topics or brokers are used.
func TrimEventsProcessedTest[
	ID eventmodels.AbstractID[ID],
	TX eventmodels.EnhancedTX,
	DB AugmentAbstractDB[ID, TX],
](
	ctx context.Context,
	t ntest.T,
	conn DB,
	dbTrimOffset time.Duration,
	backdate BackdateProcessed,
) {
	const slack = time.Minute
	run := "-" + uuid.NewString()[:8]
	topic := Name(t) + "Trim" + run
	otherTopic := Name(t) + "Other" + run

	now := time.Now()
	cutoff := now.Add(-dbTrimOffset)
	rows := []processedRow{
		{topic, "h1", "old-1", cutoff.Add(-10 * 24 * time.Hour), false},
		{topic, "h1", "old-2", cutoff.Add(-24 * time.Hour), false},
		{topic, "h2", "just-older", cutoff.Add(-slack), false},
		{topic, "h1", "just-newer", cutoff.Add(slack), true},
		{topic, "h1", "recent", now, true},
		{otherTopic, "h1", "old", cutoff.Add(-10 * 24 * time.Hour), true},
	}
	insertProcessed[ID, TX, DB](ctx, t, conn, backdate, rows)

	_, err := conn.TrimEventsProcessed(ctx, topic, now, 0, 0)
	require.Error(t, err, "batch size must be positive")
	_, err = conn.TrimEventsProcessed(ctx, topic, now, 1, -time.Second)
	require.Error(t, err, "pause must not be negative")

	// batch size 1 makes every deleted row its own statement
	deleted, err := conn.TrimEventsProcessed(ctx, topic, now, 1, time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, int64(3), deleted, "deleted rows")
	requireProcessedKept[ID, TX, DB](ctx, t, conn, rows)

	deleted, err = conn.TrimEventsProcessed(ctx, topic, now, 10, 0)
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted, "nothing left to delete")
}

// TrimExactlyOnceTest runs TrimExactlyOnceDeliveryRecords with real Kafka topics. Records are
// kept for the topic's retention.ms + segment.ms, its longest dead-letter topic's retention.ms +
// segment.ms, the broker's log.retention.check.interval.ms, the margin, and the database's trim
// offset. Each of those has a row that is only kept when that duration is included. Topics that
// must not be trimmed keep even very old rows.
func TrimExactlyOnceTest[
	ID eventmodels.AbstractID[ID],
	TX eventmodels.EnhancedTX,
	DB AugmentAbstractDB[ID, TX],
](
	ctx context.Context,
	t ntest.T,
	conn DB,
	brokers Brokers,
	prefix Prefix,
	dbTrimOffset time.Duration,
	backdate BackdateProcessed,
) {
	const (
		topicRetention = 2 * time.Hour
		topicSegment   = 30 * time.Minute
		dlRetention    = 3 * time.Hour
		dlSegment      = time.Hour
		margin         = 10 * time.Minute
		// covers the time between computing the expected cutoff and trim computing its own
		timingTolerance = 2 * time.Minute
	)

	lib := events.New[ID, TX, DB]()
	lib.SkipNotifierSupport()
	lib.SetPrefix(string(prefix))
	lib.SetTracerConfig(GetTracerConfig(t))
	lib.Configure(conn, TracerProvider(t, string(prefix)+"TrimExactlyOnce"), false, events.SASLConfigFromString(os.Getenv("KAFKA_SASL")), nil, brokers)
	ctx = TracerContext(ctx, t)
	defer lib.Shutdown(ctx)

	ms := func(d time.Duration) string { return strconv.FormatInt(d.Milliseconds(), 10) }
	setConfig := func(topic string, kv ...string) {
		entries := make([]kafka.ConfigEntry, 0, len(kv)/2)
		for i := 0; i < len(kv); i += 2 {
			entries = append(entries, kafka.ConfigEntry{ConfigName: kv[i], ConfigValue: kv[i+1]})
		}
		lib.SetTopicConfig(kafka.TopicConfig{Topic: topic, ConfigEntries: entries})
	}

	run := "-" + uuid.NewString()[:8]
	cg := events.NewConsumerGroup(Name(t) + run)
	trimmed := eventmodels.BindTopicTx[MyEvent, ID, TX, DB](Name(t) + "Trimmed" + run)
	createTime := eventmodels.BindTopicTx[MyEvent, ID, TX, DB](Name(t) + "CreateTime" + run)
	compact := eventmodels.BindTopicTx[MyEvent, ID, TX, DB](Name(t) + "Compact" + run)
	idempotent := eventmodels.BindTopicTx[MyEvent, ID, TX, DB](Name(t) + "Idempotent" + run)

	setConfig(trimmed.Topic(), "cleanup.policy", "delete", "retention.ms", ms(topicRetention), "segment.ms", ms(topicSegment))
	// longer than the trimmed topic's, so it is used instead of a copy of the trimmed topic's config
	setConfig(events.DeadLetterTopic(trimmed.Topic(), cg), "cleanup.policy", "delete", "retention.ms", ms(dlRetention), "segment.ms", ms(dlSegment))
	setConfig(createTime.Topic(), "cleanup.policy", "delete", "retention.ms", ms(topicRetention), "segment.ms", ms(topicSegment), "message.timestamp.type", "CreateTime")
	setConfig(compact.Topic(), "cleanup.policy", "compact")
	setConfig(idempotent.Topic(), "cleanup.policy", "delete", "retention.ms", ms(topicRetention), "segment.ms", ms(topicSegment))

	noopTx := func(context.Context, TX, eventmodels.Event[MyEvent]) error { return nil }
	noop := func(context.Context, eventmodels.Event[MyEvent]) error { return nil }
	lib.ConsumeExactlyOnce(cg, eventmodels.OnFailureRetryLater, "trimmed", trimmed.HandlerTx(noopTx))
	lib.ConsumeExactlyOnce(cg, eventmodels.OnFailureBlock, "createTime", createTime.HandlerTx(noopTx))
	lib.ConsumeExactlyOnce(cg, eventmodels.OnFailureBlock, "compact", compact.HandlerTx(noopTx))
	lib.ConsumeIdempotent(cg, eventmodels.OnFailureBlock, "idempotent", idempotent.Handler(noop))

	checkInterval := brokerRetentionCheckInterval(ctx, t, brokers)
	t.Logf("broker log.retention.check.interval.ms is %s, database trim offset is %s", checkInterval, dbTrimOffset)

	start := time.Now()
	keep := topicRetention + topicSegment + dlRetention + dlSegment + checkInterval + margin
	trimOlderThan := start.Add(-keep - dbTrimOffset)
	veryOld := trimOlderThan.Add(-48 * time.Hour)
	rows := []processedRow{
		{trimmed.Topic(), "trimmed", "very-old-1", veryOld, false},
		{trimmed.Topic(), "trimmed", "very-old-2", veryOld, false},
		{trimmed.Topic(), "trimmed", "just-older", trimOlderThan.Add(-timingTolerance), false},
		{trimmed.Topic(), "trimmed", "just-newer", trimOlderThan.Add(timingTolerance), true},
		{trimmed.Topic(), "trimmed", "needs-margin", trimOlderThan.Add(margin - timingTolerance), true},
		{trimmed.Topic(), "trimmed", "needs-dead-letter", trimOlderThan.Add(dlRetention + dlSegment - timingTolerance), true},
		{trimmed.Topic(), "trimmed", "needs-explicit-dead-letter", trimOlderThan.Add(dlRetention + dlSegment - topicRetention - topicSegment - timingTolerance), true},
		{trimmed.Topic(), "trimmed", "needs-db-offset", trimOlderThan.Add(dbTrimOffset - timingTolerance), true},
		{trimmed.Topic(), "trimmed", "recent", start, true},
		{createTime.Topic(), "createTime", "very-old", veryOld, true},
		{compact.Topic(), "compact", "very-old", veryOld, true},
		{idempotent.Topic(), "idempotent", "very-old", veryOld, true},
	}
	if checkInterval > 2*timingTolerance {
		rows = append(rows, processedRow{trimmed.Topic(), "trimmed", "needs-check-interval", trimOlderThan.Add(checkInterval - timingTolerance), true})
	}
	insertProcessed[ID, TX, DB](ctx, t, conn, backdate, rows)

	// batch size 2 with 3 rows to delete takes more than one delete statement
	require.NoError(t, lib.TrimExactlyOnceDeliveryRecords(ctx, margin, 2, 0))
	requireProcessedKept[ID, TX, DB](ctx, t, conn, rows)
}

func insertProcessed[
	ID eventmodels.AbstractID[ID],
	TX eventmodels.EnhancedTX,
	DB AugmentAbstractDB[ID, TX],
](ctx context.Context, t ntest.T, conn DB, backdate BackdateProcessed, rows []processedRow) {
	for _, r := range rows {
		require.NoErrorf(t, conn.Transact(ctx, func(tx TX) error {
			return conn.MarkEventProcessed(ctx, tx, r.topic, trimTestSource, r.id, r.handler)
		}), "insert %s/%s", r.topic, r.id)
		require.NoErrorf(t, backdate(ctx, r.topic, r.id, r.processedAt), "backdate %s/%s", r.topic, r.id)
	}
}

// requireProcessedKept checks each row by marking it processed again in a transaction that is rolled back.
func requireProcessedKept[
	ID eventmodels.AbstractID[ID],
	TX eventmodels.EnhancedTX,
	DB AugmentAbstractDB[ID, TX],
](ctx context.Context, t ntest.T, conn DB, rows []processedRow) {
	// Returning this error makes Transact roll back the check.
	const errRollbackCheckExists errors.String = "rollback check"

	for _, r := range rows {
		var markErr error
		// Check whether the row exists, without changing it by always return error.
		_ = conn.Transact(ctx, func(tx TX) error {
			markErr = conn.MarkEventProcessed(ctx, tx, r.topic, trimTestSource, r.id, r.handler)
			return errRollbackCheckExists
		})
		kept := errors.Is(markErr, eventmodels.ErrAlreadyProcessed)
		if !kept {
			require.NoErrorf(t, markErr, "check %s/%s", r.topic, r.id)
		}
		assert.Equalf(t, r.wantKept, kept, "kept %s/%s with processedAt %s", r.topic, r.id, r.processedAt.UTC())
	}
}

func brokerRetentionCheckInterval(ctx context.Context, t ntest.T, brokers Brokers) time.Duration {
	const configName = "log.retention.check.interval.ms"
	mechanism := events.SASLConfigFromString(os.Getenv("KAFKA_SASL"))
	dialer := &kafka.Dialer{Timeout: 10 * time.Second, SASLMechanism: mechanism}
	c, err := dialer.DialContext(ctx, "tcp", brokers[0])
	require.NoError(t, err)
	controller, err := c.Controller()
	_ = c.Close()
	require.NoError(t, err)
	client := &kafka.Client{
		Addr:      kafka.TCP(net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))),
		Transport: &kafka.Transport{SASL: mechanism},
	}
	resp, err := client.DescribeConfigs(ctx, &kafka.DescribeConfigsRequest{
		Resources: []kafka.DescribeConfigRequestResource{{
			ResourceType: kafka.ResourceTypeBroker,
			ResourceName: strconv.Itoa(controller.ID),
			ConfigNames:  []string{configName},
		}},
	})
	require.NoError(t, err)
	require.Len(t, resp.Resources, 1)
	require.NoError(t, resp.Resources[0].Error)
	for _, e := range resp.Resources[0].ConfigEntries {
		if e.ConfigName == configName {
			v, err := strconv.ParseInt(e.ConfigValue, 10, 64)
			require.NoError(t, err)
			return time.Duration(v) * time.Millisecond
		}
	}
	require.FailNow(t, configName+" missing")
	return 0
}
