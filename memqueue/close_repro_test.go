package memqueue_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/vmihailenco/taskq/v3"
	"github.com/vmihailenco/taskq/v3/memqueue"
)

func TestCloseTimeoutDoesNotWaitForDelayedRetries(t *testing.T) {
	ctx := context.Background()
	q := memqueue.NewQueue(&taskq.QueueOptions{
		Name:    "test-close-delayed",
		Storage: taskq.NewLocalStorage(),
	})

	processed := make(chan struct{}, 10)
	task := taskq.RegisterTask(&taskq.TaskOptions{
		Name: "test-close-delayed",
		Handler: func() error {
			select {
			case processed <- struct{}{}:
			default:
			}
			return errors.New("always failing")
		},
		RetryLimit: 10,
		MinBackoff: time.Minute,
		MaxBackoff: time.Minute,
	})

	if err := q.Add(task.WithArgs(ctx)); err != nil {
		t.Fatalf("Add failed: %s", err)
	}

	select {
	case <-processed:
	case <-time.After(5 * time.Second):
		t.Fatal("handler was never invoked")
	}

	timeout := 2 * time.Second
	start := time.Now()
	err := q.CloseTimeout(timeout)
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("CloseTimeout failed: %s", err)
	}
	t.Logf("CloseTimeout returned after %s: %s", elapsed, err)
	if elapsed >= timeout/2 {
		t.Fatalf("CloseTimeout took %s (timeout=%s), it should not wait for delayed retries",
			elapsed, timeout)
	}
}

func TestCloseUnderConcurrentAddAndPurge(t *testing.T) {
	ctx := context.Background()

	for i := 0; i < 20; i++ {
		taskq.Tasks.Reset()
		name := fmt.Sprintf("test-close-race-%d", i)
		q := memqueue.NewQueue(&taskq.QueueOptions{
			Name:    name,
			Storage: taskq.NewLocalStorage(),
		})
		task := taskq.RegisterTask(&taskq.TaskOptions{
			Name: name,
			Handler: func() error {
				return errors.New("boom")
			},
			RetryLimit: 3,
			MinBackoff: time.Millisecond,
			MaxBackoff: 5 * time.Millisecond,
		})

		var wg sync.WaitGroup
		for j := 0; j < 20; j++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = q.Add(task.WithArgs(ctx))
				_ = q.Purge()
			}()
		}
		wg.Wait()

		done := make(chan error, 1)
		go func() {
			done <- q.CloseTimeout(5 * time.Second)
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("CloseTimeout failed: %s", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("CloseTimeout deadlocked or waited for the full timeout")
		}
	}
}
