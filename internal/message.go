package internal

import (
	"time"

	"github.com/google/uuid"
)

type Message struct {
	Id        string `json:"id"`
	Name      string `json:"name"`
	Timestamp int64  `json:"timestamp"`
	Data      string `json:"data"`
}

func MakeMessage(name string, data string) Message {
	return Message{
		Id:        uuid.New().String(),
		Name:      name,
		Timestamp: time.Now().UnixNano() / 1000,
		Data:      data,
	}
}

func (m *Message) GetTime() time.Time {
	return time.Unix(0, m.Timestamp*int64(time.Microsecond))
}
