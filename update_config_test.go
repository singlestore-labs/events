package events

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/memsql/ntest"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/require"

	"github.com/singlestore-labs/events/eventmodels"
)

func TestUpdateTopicConfigs(t *testing.T) {
	t.Parallel()
	ntest.RunTest(ntest.BufferedLogger(t), CommonInjectors, func(t ntest.T, ctx context.Context, brokers Brokers) {
		lib := New[eventmodels.BinaryEventID, *NoDBTx, *NoDB]()
		lib.SetPrefix("UTC" + uuid.NewString()[:8] + "_")
		lib.Configure(nil, TracerProvider(t, "UTC"), false, SASLConfigFromString(os.Getenv("KAFKA_SASL")), nil, brokers)
		isShutdown := false
		defer func() {
			if !isShutdown {
				lib.Shutdown(ctx)
			}
		}()

		const topic = "updateConfig"
		setRetention := func(ms string) {
			lib.SetTopicConfig(kafka.TopicConfig{Topic: topic, ConfigEntries: []kafka.ConfigEntry{
				{ConfigName: "retention.ms", ConfigValue: ms},
			}})
		}
		kafkaValue := func(name string) string {
			resp, err := lib.describeTopicConfigs(ctx, []string{topic})
			require.NoError(t, err)
			require.Len(t, resp.Resources, 1)
			require.NoError(t, resp.Resources[0].Error)
			for _, e := range resp.Resources[0].ConfigEntries {
				if e.ConfigName == name {
					return e.ConfigValue
				}
			}
			return ""
		}
		alterInKafka := func(name, value string) {
			client, err := lib.getController(ctx)
			require.NoError(t, err)
			resp, err := client.IncrementalAlterConfigs(ctx, &kafka.IncrementalAlterConfigsRequest{
				Resources: []kafka.IncrementalAlterConfigsRequestResource{{
					ResourceType: kafka.ResourceTypeTopic,
					ResourceName: lib.addPrefix(topic),
					Configs: []kafka.IncrementalAlterConfigsRequestConfig{{
						Name:            name,
						Value:           value,
						ConfigOperation: kafka.ConfigOperationSet,
					}},
				}},
			})
			require.NoError(t, err)
			for _, r := range resp.Resources {
				require.NoError(t, r.Error)
			}
		}
		cachedValue := func(name string) (string, bool) {
			entries, ok := lib.getKafkaTopicConfig(topic)
			require.True(t, ok, "configs for %s are cached", topic)
			for _, e := range entries {
				if e.ConfigName == name {
					return e.ConfigValue, true
				}
			}
			return "", false
		}
		isCached := func() bool {
			_, ok := lib.getKafkaTopicConfig(topic)
			return ok
		}

		t.Log("missing topic is created with the registered config")
		resp, err := lib.describeTopicConfigs(ctx, []string{topic})
		require.NoError(t, err)
		require.Len(t, resp.Resources, 1)
		require.Error(t, resp.Resources[0].Error, "topic does not exist before the update")
		setRetention("3600000")
		require.NoError(t, lib.UpdateTopicConfigs(ctx))
		require.Equal(t, "3600000", kafkaValue("retention.ms"))
		require.Equal(t, "LogAppendTime", kafkaValue("message.timestamp.type"))
		require.True(t, isCached(), "configs are cached when nothing had to change")
		v, _ := cachedValue("retention.ms")
		require.Equal(t, "3600000", v)

		t.Log("changed config is applied and a Kafka-only config is left alone")
		alterInKafka("max.message.bytes", "2000000")
		setRetention("7200000")
		require.Equal(t, "3600000", kafkaValue("retention.ms"), "SetTopicConfig alone does not change Kafka")
		require.NoError(t, lib.UpdateTopicConfigs(ctx))
		require.Equal(t, "7200000", kafkaValue("retention.ms"))
		require.Equal(t, "2000000", kafkaValue("max.message.bytes"))
		require.False(t, isCached(), "cache is dropped after an alter")

		t.Log("nothing changed: cache is filled again with every config Kafka reports")
		require.NoError(t, lib.UpdateTopicConfigs(ctx))
		require.True(t, isCached(), "configs are cached when nothing had to change")
		v, _ = cachedValue("retention.ms")
		require.Equal(t, "7200000", v)
		for _, name := range []string{"max.message.bytes", "cleanup.policy", "segment.ms", "message.timestamp.type"} {
			v, ok := cachedValue(name)
			require.True(t, ok, "%s is cached although it was not registered", name)
			require.Equal(t, kafkaValue(name), v, "cached %s matches Kafka", name)
		}

		t.Log("a change made directly in Kafka is corrected, even with a stale cache")
		alterInKafka("retention.ms", "1000")
		require.Equal(t, "1000", kafkaValue("retention.ms"))
		v, _ = cachedValue("retention.ms")
		require.Equal(t, "7200000", v, "cache is stale")
		require.NoError(t, lib.UpdateTopicConfigs(ctx))
		require.Equal(t, "7200000", kafkaValue("retention.ms"))

		t.Log("update after shutdown fails")
		lib.Shutdown(ctx)
		isShutdown = true
		require.Error(t, lib.UpdateTopicConfigs(ctx))
	})
}
