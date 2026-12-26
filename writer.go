package mongo

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	log "github.com/go-pkgz/lgr"
	driver "go.mongodb.org/mongo-driver/mongo"
)

// BufferedWriter defines interface for writes and flush
type BufferedWriter interface {
	Write(rec interface{}) error
	Flush() error
	Close() error
}

// BufferedWriterMongo collects records in local buffer and writes them to mongo as it is filled.
// Write, Flush and Close are thread safe. WithCollection changes the collection passed to NewBufferedWriter.
// WithAutoFlush also writes the buffer if there was no Write for the given time.
type BufferedWriterMongo struct {
	client         *driver.Client
	bufferSize     int
	db, collection string

	cancel context.CancelFunc // stops the auto-flusher, nil if there was none

	buffer        []interface{}
	lock          sync.Mutex
	lastWriteTime time.Time
}

// NewBufferedWriter makes a batch writer for the given client, db, collection and size of the buffer
func NewBufferedWriter(client *driver.Client, db, collection string, size int) *BufferedWriterMongo {
	if size == 0 {
		size = 1
	}
	return &BufferedWriterMongo{
		bufferSize: size,
		db:         db,
		collection: collection,
		buffer:     make([]interface{}, 0, size+1),
		client:     client,
	}
}

// WithCollection sets custom collection to use with writer
func (bw *BufferedWriterMongo) WithCollection(collection string) *BufferedWriterMongo {
	bw.collection = collection
	return bw
}

// WithAutoFlush sets auto flush duration, a new call replaces the duration and zero turns auto flush off
func (bw *BufferedWriterMongo) WithAutoFlush(duration time.Duration) *BufferedWriterMongo {
	bw.lock.Lock()
	defer bw.lock.Unlock()
	if bw.cancel != nil {
		bw.cancel() // terminate the auto-flusher of the previous call
	}
	if duration > 0 {
		var ctx context.Context
		ctx, bw.cancel = context.WithCancel(context.Background())
		go bw.autoFlush(ctx, duration)
	}
	return bw
}

// autoFlush flushes the buffer if there was no Write for the given duration, until the context is canceled
func (bw *BufferedWriterMongo) autoFlush(ctx context.Context, duration time.Duration) {
	ticker := time.NewTicker(duration)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			err := bw.synced(func() error {
				// a pending tick must leave the buffer for a Close retry
				if ctx.Err() != nil || len(bw.buffer) == 0 || time.Since(bw.lastWriteTime) <= duration {
					return nil
				}
				return bw.flush()
			})
			if err != nil {
				log.Printf("[WARN] flush failed, %s", err)
			}
		case <-ctx.Done():
			return
		}
	}
}

// Write adds the record to the buffer and writes the buffer to mongo when it is full
func (bw *BufferedWriterMongo) Write(rec interface{}) error {
	return bw.synced(func() error {
		bw.lastWriteTime = time.Now()
		bw.buffer = append(bw.buffer, rec)
		if len(bw.buffer) >= bw.bufferSize {
			if err := bw.writeBuffer(); err != nil {
				return fmt.Errorf("failed to write to %s/%s, %w", bw.db, bw.collection, err)
			}
			bw.buffer = bw.buffer[0:0]
		}
		return nil
	})
}

// Flush writes everything left in buffer to mongo
func (bw *BufferedWriterMongo) Flush() error {
	return bw.synced(bw.flush)
}

// flush writes the buffer and empties it, also after an error. Called under the lock.
func (bw *BufferedWriterMongo) flush() error {
	err := bw.writeBuffer()
	bw.buffer = bw.buffer[0:0]
	if err != nil {
		return fmt.Errorf("failed to flush to %s/%s, %w", bw.db, bw.collection, err)
	}
	return nil
}

// Close flushes all in-fly records and terminates background auto-flusher
func (bw *BufferedWriterMongo) Close() (err error) {
	return bw.synced(func() error {
		if err = bw.writeBuffer(); err == nil {
			bw.buffer = bw.buffer[0:0]
		}
		if bw.cancel != nil {
			bw.cancel()
		}
		return err
	})
}

// writeBuffer sends all collected records to mongo
func (bw *BufferedWriterMongo) writeBuffer() (err error) {

	if len(bw.buffer) == 0 {
		return nil
	}

	coll := bw.client.Database(bw.db).Collection(bw.collection)
	_, err = coll.InsertMany(context.Background(), bw.buffer) // not the auto-flusher's context, it is canceled when Close runs again
	var bwe driver.BulkWriteException
	if errors.As(err, &bwe) && len(bwe.WriteErrors) > 0 {
		bw.buffer = bw.buffer[bwe.WriteErrors[0].Index:] // the insert is ordered, a retry must not store the records before it again
	}
	return err
}

func (bw *BufferedWriterMongo) synced(fn func() error) error {
	bw.lock.Lock()
	defer bw.lock.Unlock()
	return fn()
}
