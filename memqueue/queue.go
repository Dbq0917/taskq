package memqueue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vmihailenco/taskq/v3"
	"github.com/vmihailenco/taskq/v3/internal"
	"github.com/vmihailenco/taskq/v3/internal/msgutil"
)

type scheduler struct {
	timerLock sync.Mutex
	timerMap  map[*taskq.Message]*time.Timer
}

func newScheduler() scheduler {
	return scheduler{
		timerMap: make(map[*taskq.Message]*time.Timer),
	}
}

func (q *scheduler) Schedule(msg *taskq.Message, fn func()) {
	q.timerLock.Lock()

	timer := time.AfterFunc(msg.Delay, func() {
		q.timerLock.Lock()
		_, ok := q.timerMap[msg]
		if ok {
			delete(q.timerMap, msg)
		}
		q.timerLock.Unlock()

		// The entry was removed by Remove/Purge/Close, which has already
		// balanced the message bookkeeping and must not be touched again.
		if !ok {
			return
		}
		fn()
	})

	q.timerMap[msg] = timer
	q.timerLock.Unlock()
}

func (q *scheduler) Remove(msg *taskq.Message) {
	q.timerLock.Lock()
	defer q.timerLock.Unlock()

	timer, ok := q.timerMap[msg]
	if ok {
		timer.Stop()
		delete(q.timerMap, msg)
	}
}

// Purge cancels every pending timer and returns the number of cancelled
// messages so the caller can balance the queue bookkeeping exactly once.
func (q *scheduler) Purge() int {
	q.timerLock.Lock()
	defer q.timerLock.Unlock()

	n := len(q.timerMap)
	for msg, timer := range q.timerMap {
		timer.Stop()
		delete(q.timerMap, msg)
	}

	return n
}

//------------------------------------------------------------------------------

const (
	stateRunning = 0
	stateClosing = 1
	stateClosed  = 2
)

type Queue struct {
	opt *taskq.QueueOptions

	sync    bool
	noDelay bool

	// closeMu guards queue state transitions together with every wg
	// mutation, so Add can never race with the negative accounting done
	// by Close/Purge and drive the WaitGroup counter below zero.
	closeMu sync.Mutex

	wg       sync.WaitGroup
	consumer *taskq.Consumer

	scheduler scheduler

	_state int32
}

var _ taskq.Queue = (*Queue)(nil)

func NewQueue(opt *taskq.QueueOptions) *Queue {
	return NewQueueMaybeConsumer(true, opt)
}

func NewQueueMaybeConsumer(startConsumer bool, opt *taskq.QueueOptions) *Queue {
	opt.Init()

	q := &Queue{
		opt:       opt,
		scheduler: newScheduler(),
	}

	q.consumer = taskq.NewConsumer(q)
	if startConsumer {
		if err := q.consumer.Start(context.Background()); err != nil {
			panic(err)
		}
	}

	return q
}

func (q *Queue) Name() string {
	return q.opt.Name
}

func (q *Queue) String() string {
	return fmt.Sprintf("queue=%q", q.Name())
}

func (q *Queue) Options() *taskq.QueueOptions {
	return q.opt
}

func (q *Queue) Consumer() taskq.QueueConsumer {
	return q.consumer
}

func (q *Queue) SetSync(sync bool) {
	q.sync = sync
}

func (q *Queue) SetNoDelay(noDelay bool) {
	q.noDelay = noDelay
}

// Close is like CloseTimeout with 30 seconds timeout.
func (q *Queue) Close() error {
	return q.CloseTimeout(30 * time.Second)
}

// CloseTimeout closes the queue waiting for pending messages to be processed.
func (q *Queue) CloseTimeout(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)

	q.closeMu.Lock()
	if !atomic.CompareAndSwapInt32(&q._state, stateRunning, stateClosing) {
		q.closeMu.Unlock()
		return fmt.Errorf("taskq: %s is already closed", q)
	}
	q.closeMu.Unlock()

	// 1. Reject new messages (Add checks the state before touching wg).
	// 2. Cancel delayed messages held by timers. They never reached the
	//    consumer, so their bookkeeping is settled here instead of being
	//    re-delivered while we are shutting down.
	q.closeMu.Lock()
	q.wg.Add(-q.scheduler.Purge())
	q.closeMu.Unlock()

	// 3. Stop delivery: fetchers exit first, then workers drain the
	//    messages they have already started. Messages still buffered when
	//    the workers exit are unstarted and are settled by Purge below.
	if err := q.consumer.StopTimeout(time.Until(deadline)); err != nil {
		internal.Logger.Printf("taskq: %s consumer stop failed: %s", q, err)
	}

	// 4. Settle anything that was buffered but never processed. At this
	//    point no worker or timer can touch these messages anymore.
	q.closeMu.Lock()
	if err := q.purgeLocked(); err != nil {
		internal.Logger.Printf("taskq: %s purge failed: %s", q, err)
	}
	q.closeMu.Unlock()

	if !atomic.CompareAndSwapInt32(&q._state, stateClosing, stateClosed) {
		panic("not reached")
	}

	// 5. Everything that could still be in flight has either finished and
	//    balanced wg itself or been settled above, so this returns at once.
	return q.WaitTimeout(time.Until(deadline))
}

func (q *Queue) WaitTimeout(timeout time.Duration) error {
	done := make(chan struct{}, 1)
	go func() {
		q.wg.Wait()
		done <- struct{}{}
	}()

	select {
	case <-done:
	case <-time.After(timeout):
		return fmt.Errorf("taskq: %s: messages are not processed after %s", q.consumer, timeout)
	}

	return nil
}

func (q *Queue) Len() (int, error) {
	return q.consumer.Len(), nil
}

// Add adds message to the queue.
func (q *Queue) Add(msg *taskq.Message) error {
	q.closeMu.Lock()
	defer q.closeMu.Unlock()

	if !q.running() {
		return fmt.Errorf("taskq: %s is closed", q)
	}
	if msg.TaskName == "" {
		return internal.ErrTaskNameRequired
	}
	if q.isDuplicate(msg) {
		msg.Err = taskq.ErrDuplicate
		return nil
	}
	q.wg.Add(1)
	err := q.enqueueMessage(msg)
	if err != nil {
		q.wg.Done()
	}
	return err
}

func (q *Queue) enqueueMessage(msg *taskq.Message) error {
	if (q.noDelay || q.sync) && msg.Delay > 0 {
		msg.Delay = 0
	}
	msg.ReservedCount++

	if q.sync {
		return q.consumer.Process(msg)
	}

	if msg.Delay > 0 {
		q.scheduler.Schedule(msg, func() {
			// If the queue started closing while we were waiting, just
			// return. Close/Purge already settled the bookkeeping.
			if q.closed() {
				return
			}
			msg.Delay = 0
			_ = q.consumer.Add(msg)
		})
		return nil
	}
	return q.consumer.Add(msg)
}

func (q *Queue) ReserveN(_ context.Context, _ int, _ time.Duration) ([]taskq.Message, error) {
	return nil, internal.ErrNotSupported
}

func (q *Queue) Release(msg *taskq.Message) error {
	// Shallow copy.
	clone := *msg
	clone.Err = nil
	return q.enqueueMessage(&clone)
}

func (q *Queue) Delete(msg *taskq.Message) error {
	q.scheduler.Remove(msg)
	q.wg.Done()
	return nil
}

func (q *Queue) DeleteBatch(msgs []*taskq.Message) error {
	if len(msgs) == 0 {
		return errors.New("taskq: no messages to delete")
	}
	for _, msg := range msgs {
		if err := q.Delete(msg); err != nil {
			return err
		}
	}
	return nil
}

func (q *Queue) Purge() error {
	q.closeMu.Lock()
	defer q.closeMu.Unlock()
	return q.purgeLocked()
}

// purgeLocked cancels pending timers and discards buffered messages.
// Consumer callbacks (Delete) balance wg without taking closeMu, so the
// caller must hold closeMu while the wg counter is being adjusted here.
func (q *Queue) purgeLocked() error {
	// Cancel delayed messages first and settle their bookkeeping.
	q.wg.Add(-q.scheduler.Purge())

	// Then discard messages that were buffered but never started.
	return q.consumer.Purge()
}

func (q *Queue) closed() bool {
	return !q.running()
}

func (q *Queue) running() bool {
	return atomic.LoadInt32(&q._state) == stateRunning
}

func (q *Queue) isDuplicate(msg *taskq.Message) bool {
	if msg.Name == "" {
		return false
	}
	return q.opt.Storage.Exists(msg.Ctx, msgutil.FullMessageName(q, msg))
}
