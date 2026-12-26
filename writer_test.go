package mongo

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	driver "go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestWriter(t *testing.T) {

	count := func(coll *driver.Collection) (res int) {
		count, err := coll.CountDocuments(context.Background(), bson.M{})
		assert.Nil(t, err)
		return int(count)
	}

	mg, coll, teardown := MakeTestConnection(t)
	defer teardown()

	var wr BufferedWriter = NewBufferedWriter(mg, "test", coll.Name(), 3)
	assert.Nil(t, wr.Write(bson.M{"key1": "val1"}), "write rec #1")
	assert.Nil(t, wr.Write(bson.M{"key2": "val2"}), "write rec #2")

	assert.Equal(t, 0, count(coll), "nothing yet")

	assert.Nil(t, wr.Write(bson.M{"key3": "val3"}), "write rec #3")
	assert.Equal(t, 3, count(coll), "all 3 records in")

	assert.Nil(t, wr.Write(bson.M{"key4": "val4"}), "write rec #4")
	assert.Equal(t, 3, count(coll), "still 3 records")

	assert.Nil(t, wr.Flush())
	assert.Equal(t, 4, count(coll), "all 4 records")

	assert.Nil(t, wr.Flush())
	assert.Equal(t, 4, count(coll), "still 4 records, nothing left to flush")

	assert.Nil(t, wr.Close())
}

func TestWriter_CloseTwice(t *testing.T) {
	for _, autoFlush := range []time.Duration{0, time.Minute} {
		t.Run(autoFlush.String(), func(t *testing.T) {
			mg, coll, teardown := MakeTestConnection(t)
			defer teardown()

			wr := NewBufferedWriter(mg, "test", coll.Name(), 3).WithAutoFlush(autoFlush)
			require.NoError(t, wr.Write(bson.M{"key1": "val1"}))
			require.NoError(t, wr.Close())
			require.NoError(t, wr.Close(), "nothing left to write")

			count, err := coll.CountDocuments(context.Background(), bson.M{})
			require.NoError(t, err)
			assert.Equal(t, 1, int(count))
		})
	}
}

func TestWriter_CloseAgainAfterError(t *testing.T) {
	for _, autoFlush := range []time.Duration{0, time.Minute} {
		t.Run(autoFlush.String(), func(t *testing.T) {
			mg, coll, teardown := MakeTestConnection(t)
			defer teardown()
			_, err := coll.InsertOne(context.Background(), bson.M{"_id": "same"})
			require.NoError(t, err)

			wr := NewBufferedWriter(mg, "test", coll.Name(), 3).WithAutoFlush(autoFlush)
			require.NoError(t, wr.Write(bson.M{"_id": "same", "key1": "val1"}))
			require.Error(t, wr.Close(), "duplicate id")

			_, err = coll.DeleteOne(context.Background(), bson.M{"_id": "same"})
			require.NoError(t, err)
			require.NoError(t, wr.Close(), "written on the second call")

			count, err := coll.CountDocuments(context.Background(), bson.M{"key1": "val1"})
			require.NoError(t, err)
			assert.Equal(t, 1, int(count))
		})
	}
}

func TestWriter_CloseAgainAfterPartialWrite(t *testing.T) {
	for _, autoFlush := range []time.Duration{0, time.Minute} {
		t.Run(autoFlush.String(), func(t *testing.T) {
			mg, coll, teardown := MakeTestConnection(t)
			defer teardown()
			_, err := coll.InsertOne(context.Background(), bson.M{"_id": "same"})
			require.NoError(t, err)

			wr := NewBufferedWriter(mg, "test", coll.Name(), 4).WithAutoFlush(autoFlush)
			require.NoError(t, wr.Write(bson.M{"key1": "val1"}))
			require.NoError(t, wr.Write(bson.M{"_id": "same", "key1": "val2"}))
			require.NoError(t, wr.Write(bson.M{"key1": "val3"}))
			require.Error(t, wr.Close(), "duplicate id in the middle")

			_, err = coll.DeleteOne(context.Background(), bson.M{"_id": "same"})
			require.NoError(t, err)
			require.NoError(t, wr.Close(), "the rest is written on the second call")

			for _, val := range []string{"val1", "val2", "val3"} {
				count, err := coll.CountDocuments(context.Background(), bson.M{"key1": val})
				require.NoError(t, err)
				assert.Equal(t, 1, int(count), val)
			}
		})
	}
}

func TestWriter_WriteAgainAfterPartialWrite(t *testing.T) {
	mg, coll, teardown := MakeTestConnection(t)
	defer teardown()
	_, err := coll.InsertOne(context.Background(), bson.M{"_id": "same"})
	require.NoError(t, err)

	wr := NewBufferedWriter(mg, "test", coll.Name(), 2)
	require.NoError(t, wr.Write(bson.M{"key1": "val1"}))
	require.Error(t, wr.Write(bson.M{"_id": "same", "key1": "val2"}), "duplicate id at the end of the buffer")

	_, err = coll.DeleteOne(context.Background(), bson.M{"_id": "same"})
	require.NoError(t, err)
	require.NoError(t, wr.Write(bson.M{"key1": "val3"}), "the buffer is full again")

	for _, val := range []string{"val1", "val2", "val3"} {
		count, err := coll.CountDocuments(context.Background(), bson.M{"key1": val})
		require.NoError(t, err)
		assert.Equal(t, 1, int(count), val)
	}
}

func TestWriter_KeepsDriverError(t *testing.T) {
	tbl := []struct {
		name string
		call func(wr *BufferedWriterMongo) error
	}{
		{"write", func(wr *BufferedWriterMongo) error { return wr.Write(bson.M{"key1": "val1"}) }},
		{"flush", func(wr *BufferedWriterMongo) error { return wr.Flush() }},
		{"close", func(wr *BufferedWriterMongo) error { return wr.Close() }},
	}

	for _, tt := range tbl {
		t.Run(tt.name, func(t *testing.T) {
			mg, coll, teardown := MakeTestConnection(t)
			defer teardown()
			_, err := coll.InsertOne(context.Background(), bson.M{"_id": "same"})
			require.NoError(t, err)

			wr := NewBufferedWriter(mg, "test", coll.Name(), 2)
			require.NoError(t, wr.Write(bson.M{"_id": "same"}))
			err = tt.call(wr)
			require.Error(t, err)
			assert.True(t, driver.IsDuplicateKeyError(err), err.Error())
		})
	}
}

func TestWriter_CloseAgainWithoutServer(t *testing.T) {
	opts := options.Client().ApplyURI("mongodb://127.0.0.1:1").SetServerSelectionTimeout(300 * time.Millisecond)
	mg, err := driver.Connect(context.Background(), opts)
	require.NoError(t, err)
	defer mg.Disconnect(context.Background())

	wr := NewBufferedWriter(mg, "test", "test", 3).WithAutoFlush(50 * time.Millisecond)
	require.NoError(t, wr.Write(bson.M{"key1": "val1"}))
	require.Error(t, wr.Close())
	time.Sleep(100 * time.Millisecond) // auto-flush was due during Close, it must not take the record
	require.Error(t, wr.Close(), "the record is still there")
}

func TestWriter_WithCollection(t *testing.T) {

	mg, coll, teardown := MakeTestConnection(t)
	defer func() {
		_ = coll.Drop(context.Background())
		teardown()
	}()
	wr := NewBufferedWriter(mg, "test", coll.Name(), 3).WithCollection("coll1")
	for i := 0; i < 100; i++ {
		require.NoError(t, wr.Write(bson.M{"key1": 1, "key2": 2}))
	}
	require.NoError(t, wr.Flush())

	coll = mg.Database("test").Collection("coll1")
	count, err := coll.CountDocuments(context.Background(), bson.M{})
	assert.Nil(t, err)
	assert.Equal(t, 100, int(count))
}

func TestWriter_Parallel(t *testing.T) {
	mg, coll, teardown := MakeTestConnection(t)
	defer teardown()

	var wg sync.WaitGroup
	wr := NewBufferedWriter(mg, "test", coll.Name(), 75)

	writeMany := func() {
		for i := 0; i < 100; i++ {
			require.NoError(t, wr.Write(bson.M{"key1": 1, "key2": 2}))
		}
		require.NoError(t, wr.Flush())
		wg.Done()
	}

	for i := 0; i < 16; i++ {
		wg.Add(1)
		go writeMany()
	}

	wg.Wait()

	count, err := coll.CountDocuments(context.Background(), bson.M{})
	assert.Nil(t, err)
	assert.Equal(t, 100*16, int(count))

	assert.Nil(t, wr.Close())
}

func TestWriter_WithAutoFlush(t *testing.T) {
	mg, coll, teardown := MakeTestConnection(t)
	defer teardown()

	var wr BufferedWriter = NewBufferedWriter(mg, "test", coll.Name(), 3).WithAutoFlush(300 * time.Millisecond)
	count := func() (res int) {
		count, err := coll.CountDocuments(context.Background(), bson.M{})
		assert.Nil(t, err)
		return int(count)
	}

	assert.Nil(t, wr.Write(bson.M{"key1": "val1"}), "write rec #1")
	assert.Nil(t, wr.Write(bson.M{"key2": "val2"}), "write rec #2")
	assert.Equal(t, 0, count(), "nothing yet")

	time.Sleep(600 * time.Millisecond)
	assert.Equal(t, 2, count(), "2 records flushed")

	assert.Nil(t, wr.Write(bson.M{"key3": "val3"}), "write rec #3")
	assert.Nil(t, wr.Write(bson.M{"key4": "val4"}), "write rec #4")
	assert.Nil(t, wr.Write(bson.M{"key5": "val5"}), "write rec #5")
	assert.Equal(t, 5, count(), "5 records, flushed by size, not duration")

	assert.Nil(t, wr.Write(bson.M{"key6": "val6"}), "write rec #6")
	assert.Nil(t, wr.Write(bson.M{"key7": "val7"}), "write rec #7")
	assert.Equal(t, 5, count(), "still 5 records")

	assert.Nil(t, wr.Flush())
	assert.Equal(t, 7, count(), "all 7 records")

	assert.Nil(t, wr.Flush())
	assert.Equal(t, 7, count(), "still 7 records, nothing left to flush")
	assert.Nil(t, wr.Close())
}

func TestWriter_WithAutoFlushAgain(t *testing.T) {
	t.Run("turned off", func(t *testing.T) {
		mg, coll, teardown := MakeTestConnection(t)
		defer teardown()

		wr := NewBufferedWriter(mg, "test", coll.Name(), 3).WithAutoFlush(50 * time.Millisecond).WithAutoFlush(0)
		require.NoError(t, wr.Write(bson.M{"key1": "val1"}))
		time.Sleep(200 * time.Millisecond)
		count, err := coll.CountDocuments(context.Background(), bson.M{})
		require.NoError(t, err)
		assert.Equal(t, 0, int(count), "not flushed")

		require.NoError(t, wr.Close())
		count, err = coll.CountDocuments(context.Background(), bson.M{})
		require.NoError(t, err)
		assert.Equal(t, 1, int(count))
	})

	t.Run("shorter duration", func(t *testing.T) {
		mg, coll, teardown := MakeTestConnection(t)
		defer teardown()

		wr := NewBufferedWriter(mg, "test", coll.Name(), 3).WithAutoFlush(time.Hour).WithAutoFlush(50 * time.Millisecond)
		defer wr.Close()
		require.NoError(t, wr.Write(bson.M{"key1": "val1"}))
		assert.Eventually(t, func() bool {
			count, err := coll.CountDocuments(context.Background(), bson.M{})
			return err == nil && count == 1
		}, 5*time.Second, 20*time.Millisecond)
	})
}

func TestWriter_AutoFlusherStops(t *testing.T) {
	// synctest.Test panics if a goroutine is still running at the end
	t.Run("turned off", func(t *testing.T) {
		synctest.Test(t, func(*testing.T) {
			NewBufferedWriter(nil, "test", "test", 3).WithAutoFlush(time.Hour).WithAutoFlush(0)
		})
	})

	t.Run("closed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			wr := NewBufferedWriter(nil, "test", "test", 3).WithAutoFlush(time.Hour).WithAutoFlush(time.Minute)
			require.NoError(t, wr.Close())
		})
	})
}

func TestWriter_ParallelWithAutoFlush(t *testing.T) {
	mg, coll, teardown := MakeTestConnection(t)
	defer teardown()

	var wg sync.WaitGroup
	wr := NewBufferedWriter(mg, "test", coll.Name(), 75).WithAutoFlush(time.Millisecond)

	writeMany := func() {
		for i := 0; i < 100; i++ {
			require.NoError(t, wr.Write(bson.M{"key1": 1, "key2": 2}))
			time.Sleep(time.Millisecond * 3)
		}
		err := wr.Flush()
		require.NoError(t, err)
		wg.Done()
	}

	for i := 0; i < 16; i++ {
		wg.Add(1)
		go writeMany()
	}

	wg.Wait()

	count, err := coll.CountDocuments(context.Background(), bson.M{})
	assert.Nil(t, err)
	assert.Equal(t, 100*16, int(count))

	assert.Nil(t, wr.Close())
}
