package queue

type Job struct {
    ID      string
    Type    string
    Payload []byte
}