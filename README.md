# GoQueue

A distributed job queue built from scratch in Go.

## Performance Baseline — v0.2.0

**Environment:** Apple M1 Pro, macOS, ARM64

The queue uses a slice-based FIFO implementation
protected by `sync.Mutex`.

### Sequential benchmark

| ns/op | B/op | allocs/op |
| ----: | ---: | --------: |
| 38.98 |   64 |         1 |

### Parallel benchmark

| Goroutines | ns/op | B/op | allocs/op |
| ---------: | ----: | ---: | --------: |
|          1 | 50.67 |   64 |         1 |
|          2 | 136.8 |   79 |         1 |
|          4 | 204.4 |  109 |         0 |
|          8 | 263.6 |  113 |         0 |
|         10 | 268.9 |  114 |         0 |

Each benchmark iteration consists of one enqueue and one dequeue.

### Known limitations

- Reslicing prevents reuse of previously occupied slots.
- Frequent backing array allocations increase garbage collection pressure.
- A single mutex serializes queue operations, limiting concurrent throughput.

### Testing

- 100% statement coverage.
- No data races detected during concurrent testing.
- All eight correctness tests passing.