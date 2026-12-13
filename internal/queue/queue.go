package queue

type Queue struct {
	jobs []Job
}

func New() *Queue {
	return &Queue{}
}

func (q *Queue) Enqueue(job Job) {
	q.jobs = append(q.jobs, job)
}

func (q *Queue) Dequeue() (Job, bool) {
	if len(q.jobs) == 0 {
		return Job{}, false
	}
	job := q.jobs[0]
	q.jobs[0] = Job{} // Clear the reference to the dequeued job, so that gc can reclaim the memory if needed.
	q.jobs = q.jobs[1:]
	return job, true
}

func (q *Queue) Peek() (Job, bool) {
	if len(q.jobs) == 0 {
		return Job{}, false
	}
	return q.jobs[0], true
}

func (q *Queue) Len() int {
	return len(q.jobs)
}
