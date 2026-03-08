package golang_redis

import (
	"context"
	"fmt"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"testing"
	"time"
)

var client = redis.NewClient(&redis.Options{
	Addr: "localhost:6379",
	DB:   1,
})

func TestConnection(t *testing.T) {
	assert.NotNil(t, client)

	err := client.Close()

	assert.Nil(t, err)
}

var ctx = context.Background()

func TestPing(t *testing.T) {
	result, err := client.Ping(ctx).Result()
	assert.Nil(t, err)
	assert.Equal(t, "PONG", result)
}

func TestString(t *testing.T) {
	client.SetEx(ctx, "name", "Iqbal", 3*time.Second)
	result, err := client.Get(ctx, "name").Result()
	assert.Nil(t, err)
	assert.Equal(t, "Iqbal", result)

	time.Sleep(4 * time.Second)
	result, err = client.Get(ctx, "name").Result()
	assert.NotNil(t, err)
}

func TestList(t *testing.T) {
	client.RPush(ctx, "name", "Iqbal")
	client.RPush(ctx, "name", "Atma")
	client.RPush(ctx, "name", "Muliawan")

	assert.Equal(t, "Iqbal", client.LPop(ctx, "name").Val())
	assert.Equal(t, "Atma", client.LPop(ctx, "name").Val())
	assert.Equal(t, "Muliawan", client.LPop(ctx, "name").Val())

	client.Del(ctx, "name")
}

func TestSet(t *testing.T) {
	client.SAdd(ctx, "students", "Iqbal")
	client.SAdd(ctx, "students", "Iqbal")
	client.SAdd(ctx, "students", "Atma")
	client.SAdd(ctx, "students", "Atma")
	client.SAdd(ctx, "students", "Muliawan")
	client.SAdd(ctx, "students", "Muliawan")

	fmt.Println(client.SMembers(ctx, "students").Val())
	assert.Equal(t, int64(3), client.SCard(ctx, "students").Val())
	assert.Equal(t, []string{"Iqbal", "Atma", "Muliawan"}, client.SMembers(ctx, "students").Val())
}

func TestSortedSet(t *testing.T) {
	client.ZAdd(ctx, "scores", redis.Z{Score: 100, Member: "Iqbal"})
	client.ZAdd(ctx, "scores", redis.Z{Score: 85, Member: "Atma"})
	client.ZAdd(ctx, "scores", redis.Z{Score: 95, Member: "Muliawan"})

	assert.Equal(t, []string{"Atma", "Muliawan", "Iqbal"}, client.ZRange(ctx, "scores", 0, -1).Val())
	assert.Equal(t, "Iqbal", client.ZPopMax(ctx, "scores").Val()[0].Member)
	assert.Equal(t, "Muliawan", client.ZPopMax(ctx, "scores").Val()[0].Member)
	assert.Equal(t, "Atma", client.ZPopMax(ctx, "scores").Val()[0].Member)
}

func TestHash(t *testing.T) {
	client.HSet(ctx, "user:1", "id", "1")
	client.HSet(ctx, "user:1", "name", "Iqbal")
	client.HSet(ctx, "user:1", "email", "iqbalatma@gmail.com")

	user := client.HGetAll(ctx, "user:1").Val()

	assert.Equal(t, "1", user["id"])
	assert.Equal(t, "Iqbal", user["name"])
	assert.Equal(t, "iqbalatma@gmail.com", user["email"])

	client.Del(ctx, "user:1")
}

func TestGeoPoint(t *testing.T) {
	client.GeoAdd(ctx, "sellers", &redis.GeoLocation{
		Name:      "TOKO A",
		Longitude: 106.818489,
		Latitude:  -6.178966,
	})

	client.GeoAdd(ctx, "sellers", &redis.GeoLocation{
		Name:      "TOKO B",
		Longitude: 106.821568,
		Latitude:  -6.180662,
	})

	distance := client.GeoDist(ctx, "sellers", "TOKO A", "TOKO B", "km").Val()
	assert.Equal(t, 0.3892, distance)

	sellers := client.GeoSearch(ctx, "search", &redis.GeoSearchQuery{
		Longitude:  106.819143,
		Latitude:   -6.180182,
		Radius:     5,
		RadiusUnit: "km",
	}).Val()

	assert.Equal(t, []string{"TOKO A", "TOKO B"}, sellers)
}

func TestPipeline(t *testing.T) {

	_, err := client.Pipelined(ctx, func(pipeliner redis.Pipeliner) error {
		pipeliner.SetEx(ctx, "name", "Iqbal", 5*time.Second)
		pipeliner.SetEx(ctx, "address", "Bandung", 5*time.Second)
		return nil
	})

	assert.Nil(t, err)

	assert.Equal(t, "Iqbal", client.Get(ctx, "name").Val())
	assert.Equal(t, "Bandung", client.Get(ctx, "address").Val())
}

func TestTransaction(t *testing.T) {
	_, err := client.TxPipelined(ctx, func(pipeliner redis.Pipeliner) error {
		pipeliner.SetEx(ctx, "name", "Iqbal", 5*time.Second)
		pipeliner.SetEx(ctx, "address", "Bandung", 5*time.Second)
		return nil
	})

	assert.Nil(t, err)

	assert.Equal(t, "Iqbal", client.Get(ctx, "name").Val())
	assert.Equal(t, "Bandung", client.Get(ctx, "address").Val())
}

func TestPublishStream(t *testing.T) {
	for i := 0; i < 100; i++ {
		err := client.XAdd(ctx, &redis.XAddArgs{
			Stream: "members",
			Values: map[string]interface{}{
				"name":    "Iqbal",
				"address": "Bandung",
			},
		}).Err()
		assert.Nil(t, err)
	}
}

func TestCreateConsumerGroup(t *testing.T) {
	client.XGroupCreate(ctx, "members", "group-1", "0")
	client.XGroupCreateConsumer(ctx, "members", "group-1", "consumer-1")
	client.XGroupCreateConsumer(ctx, "members", "group-1", "consumer-2")
}

func TestGetStream(t *testing.T) {
	streams := client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    "group-1",
		Consumer: "consumer-1",
		Streams:  []string{"members", ">"},
		Count:    100,
		Block:    time.Second * 5,
	}).Val()

	for _, stream := range streams {
		for _, msg := range stream.Messages {
			fmt.Println(msg.Values)
		}
	}
}
