package queue

import (
	"bytes"
	"strconv"
	"sync"
	"testing"
)

func assertJobEqual(t *testing.T, expected, actual Job) {
	t.Helper()

	if expected.ID != actual.ID ||
		expected.Type != actual.Type ||
		!bytes.Equal(expected.Payload, actual.Payload) {
		t.Fatalf("expected job %+v, got %+v", expected, actual)
	}
}

func TestNew(t *testing.T) {
	q := New()

	if q == nil {
		t.Fatal("expected a non-nil queue")
	}

	if q.Len() != 0 {
		t.Fatalf("expected length 0, got %d", q.Len())
	}
}

func TestEnqueue(t *testing.T) {
	q := New()
	job := Job{ID: "1", Type: "test", Payload: []byte("payload")}

	q.Enqueue(job)

	if q.Len() != 1 {
		t.Fatalf("expected length 1, got %d", q.Len())
	}

	peekedJob, ok := q.Peek()
	if !ok {
		t.Fatal("expected to peek a job, but got none")
	}

	assertJobEqual(t, job, peekedJob)
}

func TestDequeue(t *testing.T) {
	q := New()
	job1 := Job{ID: "1", Type: "test", Payload: []byte("payload")}
	job2 := Job{ID: "2", Type: "test2", Payload: []byte("payload2")}

	q.Enqueue(job1)
	q.Enqueue(job2)
	dequeuedJob, ok := q.Dequeue()
	if !ok {
		t.Fatal("expected to dequeue a job, but got none")
	}

	assertJobEqual(t, job1, dequeuedJob)

	if q.Len() != 1 {
		t.Fatalf("expected length 1 after dequeue, got %d", q.Len())
	}

	dequeuedJob, ok = q.Dequeue()
	if !ok {
		t.Fatal("expected to dequeue a job, but got none")
	}

	assertJobEqual(t, job2, dequeuedJob)

	if q.Len() != 0 {
		t.Fatalf("expected length 0 after dequeue, got %d", q.Len())
	}

	_, ok = q.Dequeue()
	if ok {
		t.Fatal("expected no job to dequeue, but got one")
	}
}

func TestPeek(t *testing.T) {
	q := New()
	job := Job{ID: "1", Type: "test", Payload: []byte("payload")}

	peekedJob, ok := q.Peek()
	if ok {
		t.Fatal("expected no job to peek, but got one")
	}

	q.Enqueue(job)

	peekedJob, ok = q.Peek()
	if !ok {
		t.Fatal("expected to peek a job, but got none")
	}

	assertJobEqual(t, job, peekedJob)

	if q.Len() != 1 {
		t.Fatalf("expected length 1 after peek, got %d", q.Len())
	}

	q.Dequeue()
	_, ok = q.Peek()
	if ok {
		t.Fatal("expected no job to peek after dequeue, but got one")
	}
}

func TestInterleavedOperations(t *testing.T) {
	q := New()
	job1 := Job{ID: "1", Type: "test", Payload: []byte("payload")}
	job2 := Job{ID: "2", Type: "test2", Payload: []byte("payload2")}

	q.Enqueue(job1)
	q.Enqueue(job2)

	if q.Len() != 2 {
		t.Fatalf("expected length 2, got %d", q.Len())
	}

	dequeuedJob, ok := q.Dequeue()
	if !ok {
		t.Fatal("expected to dequeue a job, but got none")
	}
	assertJobEqual(t, job1, dequeuedJob)

	peekedJob, ok := q.Peek()
	if !ok {
		t.Fatal("expected to peek a job, but got none")
	}
	assertJobEqual(t, job2, peekedJob)

	if q.Len() != 1 {
		t.Fatalf("expected length 1 after dequeue and peek, got %d", q.Len())
	}

	dequeuedJob, ok = q.Dequeue()
	if !ok {
		t.Fatal("expected to dequeue a job, but got none")
	}
	assertJobEqual(t, job2, dequeuedJob)

	if q.Len() != 0 {
		t.Fatalf("expected length 0 after all operations, got %d", q.Len())
	}

	job3 := Job{ID: "3", Type: "test3", Payload: []byte("payload3")}
	q.Enqueue(job3)

	if q.Len() != 1 {
		t.Fatalf("expected length 1 after enqueueing job3, got %d", q.Len())
	}

	peekedJob, ok = q.Peek()
	if !ok {
		t.Fatal("expected to peek a job, but got none")
	}
	assertJobEqual(t, job3, peekedJob)
}

func TestConcurrentEnqueue(t *testing.T) {
	q := New()

	const count = 1000

	var wg sync.WaitGroup

	for i := 0; i < count; i++ {
		wg.Go(func() {
			q.Enqueue(Job{ID: "test"})
		})
	}

	wg.Wait()

	if q.Len() != count {
		t.Fatalf("expected length %d, got %d", count, q.Len())
	}
}

func TestConcurrentDequeue(t *testing.T) {
	q := New()
	const count = 1000

	for i := 0; i < count; i++ {
		q.Enqueue(Job{ID: strconv.Itoa(i)})
	}

	results := make([]Job, count)
	successes := make([]bool, count)

	var wg sync.WaitGroup

	for i := 0; i < count; i++ {
		wg.Go(func() {
			results[i], successes[i] = q.Dequeue()
		})
	}

	wg.Wait()

	seen := make(map[string]bool)
	for i := 0; i < count; i++ {
		if !successes[i] {
			t.Fatalf("dequeue operation %d failed", i)
		}
		seen[results[i].ID] = true
	}

	for i := 0; i < count; i++ {
		if !seen[strconv.Itoa(i)] {
			t.Fatalf("expected to see job with ID %d, but did not", i)
		}
	}

	if q.Len() != 0 {
		t.Fatalf("expected length 0 after all dequeues, got %d", q.Len())
	}
}

func TestConcurrentProducersAndConsumers(t *testing.T) {
	q := New()
	const count = 1000

	// Preload the queue.
	for i := 0; i < count; i++ {
		q.Enqueue(Job{ID: strconv.Itoa(i)})
	}

	results := make([]Job, count)
	successes := make([]bool, count)

	var wg sync.WaitGroup

	for i := 0; i < count; i++ {
		// Producer
		wg.Go(func() {
			q.Enqueue(Job{ID: strconv.Itoa(count + i)})
		})

		// Consumer
		wg.Go(func() {
			results[i], successes[i] = q.Dequeue()
		})
	}

	wg.Wait()

	seen := make(map[string]bool)
	for i := 0; i < count; i++ {
		if !successes[i] {
			t.Fatalf("dequeue operation %d failed", i)
		}

		seen[results[i].ID] = true
	}

	for i := 0; i < count; i++ {
		if !seen[strconv.Itoa(i)] {
			t.Fatalf("expected to see job with ID %d, but did not", i)
		}
	}

	if q.Len() != count {
		t.Fatalf("expected length %d after all operations, got %d", count, q.Len())
	}

	seen = make(map[string]bool)
	for i := 0; i < count; i++ {
		job, ok := q.Dequeue()
		if !ok {
			t.Fatalf("expected to dequeue a job, but got none")
		}
		seen[job.ID] = true
	}

	for i := count; i < 2*count; i++ {
		if !seen[strconv.Itoa(i)] {
			t.Fatalf("expected to see job with ID %d, but did not", i)
		}
	}

	if q.Len() != 0 {
		t.Fatalf("expected length 0 after all dequeues, got %d", q.Len())
	}
}
