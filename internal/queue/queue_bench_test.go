package queue

import "testing"

func BenchmarkEnqueueDequeue(b *testing.B) {
	q := New()
	job := Job{ID: "test"}

	for b.Loop() {
		q.Enqueue(job)
		q.Dequeue()
	}
}

func BenchmarkParallelEnqueueDequeue(b *testing.B) {
	q := New()
	job := Job{ID: "test"}

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			q.Enqueue(job)
			q.Dequeue()
		}
	})
}
