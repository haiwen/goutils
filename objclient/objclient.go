package objclient

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultTimeout = 30 * time.Second
)

type Client interface {
	// The caller should close the returned reader when done.
	Read(ctx context.Context, key string) (io.ReadCloser, error)
	// The WriteOptions can be empty for OSS clients. But caller must set the
	// Size option for S3 clients.
	Write(ctx context.Context, key string, r io.Reader, o *WriteOptions) error
	Exist(ctx context.Context, key string) (bool, error)
	Remove(ctx context.Context, keys ...string) error

	// Empty prefix will list every objects in the bucket. Otherwise, the
	// prefix should end with a "/".
	List(ctx context.Context, prefix string) ([]ObjectItem, error)
	Info(ctx context.Context, key string) (*ObjectInfo, error)
	Copy(ctx context.Context, src, dst string) error
}

type WriteOptions struct {
	// Size is required for S3 clients.
	Size int64
	// Metadata is optional. Keys should be lower case.
	Metadata map[string]string
}

type ObjectItem struct {
	Key          string
	Size         int64
	LastModified time.Time
}

type ObjectInfo struct {
	Size         int64
	LastModified time.Time
	Metadata     map[string]string
}

func stringToBool(s string, defaults bool) bool {
	if defaults {
		return s != "false"
	} else {
		return s == "true"
	}
}

type TimeoutReadSeeker struct {
	*TimeoutReader
	seeker io.Seeker
}

// TimeoutReader will call the cancel function if Read() was blocked for about
// 30 seconds.
type TimeoutReader struct {
	r      io.Reader
	c      io.Closer
	cancel context.CancelFunc
	readed atomic.Int64
	once   sync.Once
	done   chan struct{}
}

// newTimeoutReader returns a new timeout reader.
// Caller should close it after reading.
func newTimeoutReader(r io.Reader, c io.Closer, cancel context.CancelFunc) io.ReadCloser {
	reader := new(TimeoutReader)
	reader.r = r
	reader.c = c
	reader.cancel = cancel
	reader.done = make(chan struct{})

	go reader.timer()

	// To support retries of requests in minio-go, which require the reader to implement the Seek interface to reset the read position,
	// we need to explicitly distinguish between readers that support Seek and those that don't.
	// Use TimeoutReadSeeker for readers that implement Seek, and TimeoutReader for those that don't.
	if seeker, ok := r.(io.Seeker); ok {
		readSeeker := new(TimeoutReadSeeker)
		readSeeker.TimeoutReader = reader
		readSeeker.seeker = seeker

		return readSeeker
	}

	return reader
}

func (s *TimeoutReadSeeker) Seek(offset int64, whence int) (int64, error) {
	return s.seeker.Seek(offset, whence)
}

func (reader *TimeoutReader) Read(data []byte) (int, error) {
	n, err := reader.r.Read(data)
	reader.readed.Add(int64(n))
	return n, err
}

func (reader *TimeoutReader) Close() error {
	var err error
	reader.once.Do(func() {
		close(reader.done)
		reader.cancel()
		if reader.c != nil {
			err = reader.c.Close()
		}
	})
	return err
}

func (reader *TimeoutReader) timer() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-reader.done:
			return
		case <-ticker.C:
		}

		readed := reader.readed.Swap(0)
		if readed == 0 {
			reader.cancel()
			return
		}
	}
}
